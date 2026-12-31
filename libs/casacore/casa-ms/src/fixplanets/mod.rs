// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fix `FIELD`, `SOURCE`, and optionally `MAIN.UVW` directions (`fixplanets`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MEpoch, MPosition, MeasFrame};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::CometTable;
use casa_measures::table_measures::{MeasRefDesc, TableMeasDesc};
use casa_tables::{ArrayShapeContract, ColumnType, Table, TableOptions, TableWriteLock};
use ndarray::{ArrayD, IxDyn};
use thiserror::Error;

use crate::derived::engine::{
    RecalculateUvwOptions, detect_epoch_reference, recalculate_ms_uvw, resolve_direction_reference,
};
use crate::ms::measurement_set_table_options;
use crate::selection::columns::{load_bool_column, load_f64_column, load_i32_column};
use crate::selection::{RowGrammar, resolve_row_indices_with_grammar};
use crate::subtables::{SubTable, direction_radians};
use crate::tool_ephemeris::{ToolEphemeris, add_tool_ephemeris};
use crate::{
    MeasurementSet, MsError, MsReadPlan, MsSelection, MsSelectionIoBudget, SubtableId,
    open_measures_runtime,
};

/// Errors returned by [`apply_fixplanets`].
#[derive(Debug, Error)]
pub enum FixplanetsError {
    /// Invalid or out-of-range `reftime` value (CASA raises `TypeError`).
    #[error("{0}")]
    InvalidTime(String),
    /// Invalid `direction` value, MIME ephemeris refusal, or missing pointing data.
    #[error("{0}")]
    InvalidInput(String),
    /// Underlying MeasurementSet error.
    #[error(transparent)]
    Ms(#[from] MsError),
}

impl From<casa_tables::TableError> for FixplanetsError {
    fn from(error: casa_tables::TableError) -> Self {
        Self::Ms(error.into())
    }
}

impl From<casa_core::measures::MeasureError> for FixplanetsError {
    fn from(error: casa_core::measures::MeasureError) -> Self {
        Self::Ms(error.into())
    }
}

/// Request parameters for [`apply_fixplanets`].
#[derive(Debug, Clone)]
pub struct FixplanetsRequest {
    /// Path to the MeasurementSet to modify in place.
    pub vis: PathBuf,
    /// CASA field selector (`""` selects zero fields and warns, matching CASA).
    pub field: String,
    /// Recalculate `MAIN.UVW` coordinates in `J2000` (`reuse=False`).
    pub fixuvw: bool,
    /// Empty string to infer from `POINTING`, explicit direction (`"J2000 ..."` or
    /// `"SATURN ..."`), or path to a CASA ephemeris table directory.
    pub direction: String,
    /// Reference antenna ID or name (used when `direction` is empty).
    pub refant: String,
    /// Timestamp selector (`"first"`, `"median"`, or CASA epoch/seconds) when `direction` is empty.
    pub reftime: String,
}

impl Default for FixplanetsRequest {
    fn default() -> Self {
        Self {
            vis: PathBuf::new(),
            field: String::new(),
            fixuvw: false,
            direction: String::new(),
            refant: "0".to_string(),
            reftime: "first".to_string(),
        }
    }
}

/// Summary returned by [`apply_fixplanets`].
#[derive(Debug, Clone, Default)]
pub struct FixplanetsReport {
    /// `FIELD_ID`s matched by `field`.
    pub updated_fields: Vec<i32>,
    /// Number of `MAIN` rows whose `UVW` was recalculated (`0` when `fixuvw == false`).
    pub uvw_rows_updated: usize,
    /// Informational and warning log lines generated while applying `fixplanets`.
    pub warnings: Vec<String>,
}

enum ParsedDirection {
    Pointing,
    Fixed(MDirection),
    Ephemeris(PathBuf),
}

enum PlannedDirection {
    /// Per-field resolved directions (`Pointing` or validated `Fixed`), ready
    /// to write without further fallible resolution.
    PerField(BTreeMap<usize, MDirection>),
    /// Validated ephemeris table path ready to attach via `add_tool_ephemeris`.
    Ephemeris {
        abs_path: PathBuf,
        display_path: PathBuf,
        source_name: String,
    },
}

fn is_supported_fixed_direction_ref(refer: DirectionRef) -> bool {
    matches!(
        refer,
        DirectionRef::J2000
            | DirectionRef::MERCURY
            | DirectionRef::VENUS
            | DirectionRef::MARS
            | DirectionRef::JUPITER
            | DirectionRef::SATURN
            | DirectionRef::URANUS
            | DirectionRef::NEPTUNE
            | DirectionRef::PLUTO
            | DirectionRef::SUN
            | DirectionRef::MOON
    )
}

fn plan_direction(
    ms: &MeasurementSet,
    field_ids: &[i32],
    request: &FixplanetsRequest,
) -> Result<PlannedDirection, FixplanetsError> {
    let field_indices = field_ids
        .iter()
        .map(|&fid| {
            usize::try_from(fid)
                .map_err(|_| FixplanetsError::InvalidInput(format!("negative FIELD_ID {fid}")))
        })
        .collect::<Result<Vec<_>, _>>()?;
    match parse_direction_spec(request.direction.trim())? {
        ParsedDirection::Pointing => {
            let mut per_field = BTreeMap::new();
            for fld in field_indices {
                let dir = resolve_pointing_direction(ms, fld, &request.refant, &request.reftime)?;
                per_field.insert(fld, dir);
            }
            Ok(PlannedDirection::PerField(per_field))
        }
        ParsedDirection::Fixed(dir) => {
            if !is_supported_fixed_direction_ref(dir.refer()) {
                return Err(FixplanetsError::InvalidInput(
                    "*** Error when interpreting parameter 'direction':\n presently only J2000 and solar system objects are supported."
                        .to_string(),
                ));
            }
            Ok(PlannedDirection::PerField(
                field_indices
                    .into_iter()
                    .map(|fld| (fld, dir.clone()))
                    .collect(),
            ))
        }
        ParsedDirection::Ephemeris(ephem_path) => {
            let abs_path = ephem_path.canonicalize().map_err(|e| {
                FixplanetsError::InvalidInput(format!(
                    "failed to resolve ephemeris table {}: {e}",
                    ephem_path.display()
                ))
            })?;
            if !abs_path.join("table.dat").is_file() {
                return Err(FixplanetsError::InvalidInput(format!(
                    "failed to attach ephemeris table {}: missing table.dat",
                    ephem_path.display()
                )));
            }
            CometTable::open(&abs_path).map_err(|error| {
                FixplanetsError::InvalidInput(format!(
                    "failed to open ephemeris table {}: {error}",
                    ephem_path.display()
                ))
            })?;
            Ok(PlannedDirection::Ephemeris {
                abs_path,
                display_path: ephem_path,
                source_name: request.direction.clone(),
            })
        }
    }
}

/// Apply `fixplanets` in place to an MSv2 MeasurementSet (or Multi-MS `.mms`).
///
/// # Errors
/// Returns [`FixplanetsError::InvalidTime`] for unparseable or out-of-range `reftime`,
/// [`FixplanetsError::InvalidInput`] for bad direction/MIME file/missing pointing, or
/// [`FixplanetsError::Ms`] for underlying table/selection errors.
pub fn apply_fixplanets(request: &FixplanetsRequest) -> Result<FixplanetsReport, FixplanetsError> {
    if request.vis.as_os_str().is_empty() || !request.vis.is_dir() {
        return Err(FixplanetsError::InvalidInput(format!(
            "vis must name an existing MeasurementSet directory: {}",
            request.vis.display()
        )));
    }
    let ms = MeasurementSet::open(&request.vis)?;
    let field_ids = resolve_fixplanets_fields(&ms, &request.field)?;
    let mut report = FixplanetsReport::default();
    if field_ids.is_empty() {
        report
            .warnings
            .push("Field selection returned zero results.".to_string());
        return Ok(report);
    }
    let plan = plan_direction(&ms, &field_ids, request)?;
    drop(ms);

    let subms_paths = Table::concatenated_source_paths(&request.vis)?.unwrap_or_default();
    let targets: &[PathBuf] = if subms_paths.is_empty() {
        std::slice::from_ref(&request.vis)
    } else {
        &subms_paths
    };
    let mut seen_fields = BTreeSet::new();
    let mut seen_sources = BTreeSet::new();
    let mut seen_warnings = BTreeSet::new();
    for target in targets {
        let sub_rep = apply_fixplanets_to_ms(
            target,
            &field_ids,
            &plan,
            request.fixuvw,
            &mut seen_fields,
            &mut seen_sources,
        )?;
        report.uvw_rows_updated += sub_rep.uvw_rows_updated;
        for warning in sub_rep.warnings {
            if seen_warnings.insert(warning.clone()) {
                report.warnings.push(warning);
            }
        }
    }
    if let Some(first_subms) = subms_paths.first() {
        // Mirror updated FIELD/SOURCE subtables to the top-level MMS directory
        // only when they are distinct directories not already updated via symlinks.
        for (subname, seen) in [("FIELD", &seen_fields), ("SOURCE", &seen_sources)] {
            let top_dir = request.vis.join(subname);
            let src_dir = first_subms.join(subname);
            if top_dir.is_dir()
                && src_dir.is_dir()
                && let (Ok(ct), Ok(cs)) = (top_dir.canonicalize(), src_dir.canonicalize())
                && ct != cs
                && !seen.contains(&ct)
            {
                sync_directory_table_tree(&src_dir, &top_dir)?;
            }
        }
    }
    report.updated_fields = field_ids;
    Ok(report)
}

fn sync_directory_table_tree(src: &Path, dst: &Path) -> Result<(), FixplanetsError> {
    if let (Ok(cs), Ok(cd)) = (src.canonicalize(), dst.canonicalize())
        && cs == cd
    {
        return Ok(());
    }
    let parent = dst
        .parent()
        .ok_or_else(|| FixplanetsError::InvalidInput("subtable has no parent directory".into()))?;
    let guards = casa_tables::publication::lock_table_tree_for_replacement(dst)?;
    let tmp = tempfile::Builder::new()
        .prefix(".fixplanets-sync-")
        .tempdir_in(parent)
        .map_err(|e| FixplanetsError::InvalidInput(e.to_string()))?;
    let staged = tmp.path().join("TABLE");
    casa_tables::publication::copy_locked_table_tree(src, &staged)
        .map_err(|e| FixplanetsError::InvalidInput(e.to_string()))?;
    casa_tables::publication::exchange_directories(&staged, dst)
        .map_err(|e| FixplanetsError::InvalidInput(e.to_string()))?;
    drop(guards);
    Ok(())
}

fn apply_fixplanets_to_ms(
    ms_path: &Path,
    field_ids: &[i32],
    plan: &PlannedDirection,
    fixuvw: bool,
    seen_fields: &mut BTreeSet<PathBuf>,
    seen_sources: &mut BTreeSet<PathBuf>,
) -> Result<FixplanetsReport, FixplanetsError> {
    let ms = MeasurementSet::open(ms_path)?;
    let mut report = FixplanetsReport::default();
    let field_path =
        MeasurementSet::linked_subtable_paths_strict(ms.main_table(), SubtableId::Field)?
            .into_iter()
            .next()
            .ok_or_else(|| MsError::MissingSubtable("FIELD".into()))?;
    let source_path =
        MeasurementSet::linked_subtable_paths_strict(ms.main_table(), SubtableId::Source)
            .ok()
            .and_then(|paths| paths.into_iter().next())
            .filter(|path| path.is_dir());
    let field_indices: Vec<(i32, usize)> = field_ids
        .iter()
        .map(|&fid| {
            usize::try_from(fid)
                .map(|fld| (fid, fld))
                .map_err(|_| FixplanetsError::InvalidInput(format!("negative FIELD_ID {fid}")))
        })
        .collect::<Result<_, _>>()?;

    let canon = |p: &Path| p.canonicalize().unwrap_or_else(|_| p.to_path_buf());
    if seen_fields.insert(canon(&field_path)) {
        for &(fid, fld) in &field_indices {
            match plan {
                PlannedDirection::PerField(dirs) => {
                    let dir = &dirs[&fld];
                    let (ra, dec) = dir.as_angles();
                    if let Some(msg) = write_field_direction_at_path(
                        &field_path,
                        fld,
                        ra,
                        dec,
                        Some(dir.refer()),
                        true,
                    )? {
                        report.warnings.push(msg);
                    }
                }
                PlannedDirection::Ephemeris {
                    abs_path,
                    display_path,
                    source_name,
                } => {
                    let planet_name = ms.field()?.name(fld)?;
                    if let Some(existing) = existing_field_ephemeris_warning(&ms, fld)? {
                        report.warnings.push(format!(
                            "Will replace existing ephemeris table {existing} in the MS with {}. \
                             Ephemeris tables attached in the MS are assumed to be the ones used by \
                             the correlator and attaching a different ephemeris table may lead to \
                             scientifically wrong results.",
                            display_path.display()
                        ));
                    }
                    let sanitized = sanitize_ephem_name(&planet_name);
                    let field_sel = fid.to_string();
                    let (mut held, mut reads) = (BTreeMap::new(), BTreeMap::new());
                    let reopened_main = Table::open(TableOptions::new(ms_path))?;
                    let req = ToolEphemeris {
                        id: -1,
                        source: abs_path,
                        source_name,
                        comment: &sanitized,
                        field: &field_sel,
                        writable: true,
                    };
                    let attached = add_tool_ephemeris(&reopened_main, &req, &mut held, &mut reads)?;
                    for lock in held.into_values() {
                        lock.release()?;
                    }
                    drop(reads);
                    if !attached {
                        return Err(FixplanetsError::InvalidInput(format!(
                            "failed to attach ephemeris table {}",
                            display_path.display()
                        )));
                    }
                    // Zero FIELD offsets and reset NUM_POLY so casacore evaluates the ephemeris.
                    write_field_direction_at_path(&field_path, fld, 0.0, 0.0, None, false)?;
                }
            }
        }
    }
    drop(ms);

    let updated_ms = MeasurementSet::open(ms_path)?;
    if let Some(source_path) = source_path
        && seen_sources.insert(canon(&source_path))
    {
        for &(_, fld) in &field_indices {
            let field_tbl = updated_ms.field()?;
            let planet_name = field_tbl.name(fld)?;
            let source_id = field_tbl.source_id(fld).ok().filter(|&id| id >= 0);
            let field_time_s = field_tbl.time(fld).ok();
            let time_ref = detect_epoch_reference(field_tbl.table(), "TIME", EpochRef::UTC);
            let target_dir = match plan {
                PlannedDirection::PerField(dirs) => dirs[&fld].clone(),
                PlannedDirection::Ephemeris { .. } => {
                    updated_ms
                        .metadata_field_direction(fld, false, None)?
                        .direction
                }
            };
            update_source_direction_entry(
                &source_path,
                source_id,
                &planet_name,
                &target_dir,
                field_time_s,
                time_ref,
            )?;
        }
    }

    let mut uvw_overrides = BTreeMap::new();
    if let PlannedDirection::PerField(dirs) = plan {
        let field = updated_ms.field()?;
        let field_tbl = field.table();
        for (&fld, dir) in dirs {
            let stored_ref = resolve_direction_reference(field_tbl, "FIELD", "PHASE_DIR", fld).ok();
            if dir.refer().casacore_code() >= 32 || stored_ref != Some(dir.refer()) {
                uvw_overrides.insert(fld, dir.clone());
            }
        }
    }
    drop(updated_ms);

    report.updated_fields = field_ids.to_vec();
    if fixuvw {
        report.uvw_rows_updated = recalculate_ms_uvw(
            ms_path,
            &RecalculateUvwOptions {
                fields: Some(field_ids.to_vec()),
                target_ref: Some(DirectionRef::J2000),
                reuse: false,
                update_field_directions: false,
                field_direction_overrides: uvw_overrides,
            },
        )?;
    }
    Ok(report)
}

fn resolve_fixplanets_fields(
    ms: &MeasurementSet,
    field: &str,
) -> Result<Vec<i32>, FixplanetsError> {
    if field.trim().is_empty() {
        return Ok(Vec::new());
    }
    let ids = ms.resolve_field_selector(field)?;
    Ok(ids)
}

fn parse_direction_spec(direction: &str) -> Result<ParsedDirection, FixplanetsError> {
    if direction.is_empty() {
        return Ok(ParsedDirection::Pointing);
    }
    let direct_path = Path::new(direction);
    if direct_path.exists() {
        if direct_path.is_file() {
            return Err(FixplanetsError::InvalidInput(
                "*** Error when interpreting parameter 'direction':\n  \
                 A file is given. Use of the JPL-Horizons MIME format file is deprecated."
                    .to_string(),
            ));
        }
        return Ok(ParsedDirection::Ephemeris(direct_path.to_path_buf()));
    }
    let parts: Vec<&str> = direction.split_whitespace().collect();
    if parts.len() == 1 {
        return Err(FixplanetsError::InvalidInput(
            "*** Error when interpreting parameter 'direction':\n \
             string is neither a direction nor a table."
                .to_string(),
        ));
    }

    let (ref_str, lon_str, lat_str) = match parts.as_slice() {
        [lon, lat] => ("J2000", *lon, *lat),
        [refer, lon, lat] => (*refer, *lon, *lat),
        _ => {
            return Err(FixplanetsError::InvalidInput(
                "Incorrect format in parameter 'direction'".to_string(),
            ));
        }
    };
    let refer = ref_str.parse::<DirectionRef>().map_err(|_| {
        FixplanetsError::InvalidInput(format!(
            "*** Error 'unknown direction reference {ref_str}' when interpreting parameter 'direction': "
        ))
    })?;
    let lon_rad = parse_direction_angle(lon_str)?;
    let lat_rad = parse_direction_angle(lat_str)?;
    Ok(ParsedDirection::Fixed(MDirection::from_angles(
        lon_rad, lat_rad, refer,
    )))
}

fn parse_direction_angle(text: &str) -> Result<f64, FixplanetsError> {
    let q = Quantity::read(text).map_err(|error| {
        FixplanetsError::InvalidInput(format!(
            "*** Error '{error}' when interpreting parameter 'direction': "
        ))
    })?;
    let unit = q.unit().name();
    let rad = Unit::new("rad").expect("rad unit");
    let radians = if unit.is_empty() {
        q.value()
    } else if let Ok(radians) = q.get_value_in(&rad) {
        radians
    } else {
        let sec = Unit::new("s").expect("s unit");
        if let Ok(seconds) = q.get_value_in(&sec) {
            seconds * (std::f64::consts::TAU / 86_400.0)
        } else {
            return Err(FixplanetsError::InvalidInput(format!(
                "*** Error 'angle quantity has incompatible unit {unit}' when interpreting parameter 'direction': "
            )));
        }
    };
    if !radians.is_finite() {
        return Err(FixplanetsError::InvalidInput(format!(
            "*** Error 'non-finite angle {text}' when interpreting parameter 'direction': "
        )));
    }
    Ok(radians)
}

fn resolve_pointing_direction(
    ms: &MeasurementSet,
    field_id: usize,
    refant: &str,
    reftime: &str,
) -> Result<MDirection, FixplanetsError> {
    let thetime = resolve_reference_time(ms, field_id, reftime)?;
    let ant_sel = ms.antenna_selection_indices(refant)?;
    let antid = ant_sel.first.first().copied().ok_or_else(|| {
        FixplanetsError::InvalidInput("Antenna selection returned zero results.".to_string())
    })?;
    let ant_idx = usize::try_from(antid)
        .map_err(|_| FixplanetsError::InvalidInput(format!("invalid antenna id {antid}")))?;
    let antenna = ms.antenna()?;
    if ant_idx >= antenna.row_count() {
        return Err(FixplanetsError::InvalidInput(format!(
            "Antenna id {antid} out of range"
        )));
    }
    if antenna.flag_row(ant_idx)? {
        return Err(FixplanetsError::InvalidInput(format!(
            "Antenna id {antid} is flagged. Please select a different one."
        )));
    }
    let ant_pos = antenna.position(ant_idx)?;
    let mpos = MPosition::new_itrf(ant_pos[0], ant_pos[1], ant_pos[2]);

    let pointing = ms.pointing()?;
    let ptable = pointing.table();
    let total_p = ptable.row_count();
    if total_p == 0 {
        return Err(FixplanetsError::InvalidInput(format!(
            "Cannot find any POINTING table rows for antenna {antid} within 3 seconds of TIME {thetime}"
        )));
    }

    let (chosen_row, pointing_time) = find_pointing_row(ptable, antid, thetime)?;
    let (az_rad, el_rad, poly_order) =
        evaluate_pointing_direction(ptable, chosen_row, pointing_time, thetime)?;
    let dir_ref = resolve_direction_reference(ptable, "POINTING", "DIRECTION", chosen_row)
        .unwrap_or(DirectionRef::AZELGEO);
    let source_dir = MDirection::from_angles(az_rad, el_rad, dir_ref);
    let time_ref = detect_epoch_reference(ptable, "TIME", EpochRef::UTC);
    let eval_time = if poly_order > 0 {
        thetime
    } else {
        pointing_time
    };
    let epoch = MEpoch::from_mjd_seconds(eval_time, time_ref);
    let measures = open_measures_runtime()?;
    let frame = MeasFrame::new()
        .with_epoch(epoch)
        .with_position(mpos)
        .with_measures(measures);
    Ok(source_dir.convert_to(DirectionRef::J2000, &frame)?)
}

fn block_size(rows: usize, bytes_per_row: usize) -> Result<usize, FixplanetsError> {
    let plan = MsSelectionIoBudget::from_system_memory(1, bytes_per_row, None)
        .and_then(|b| MsReadPlan::new(rows, b))
        .map_err(|e| FixplanetsError::InvalidInput(e.to_string()))?;
    Ok(plan.rows_per_block.clamp(1, 32_768))
}

fn find_pointing_row(
    ptable: &Table,
    antid: i32,
    thetime: f64,
) -> Result<(usize, f64), FixplanetsError> {
    let total = ptable.row_count();
    let block = block_size(total, 32)?;
    let [mut tracking_half, mut tracking_3s, mut any_half, mut any_3s]: [Option<(f64, usize, f64)>;
        4] = [None; 4];
    let update = |slot: &mut Option<(f64, usize, f64)>, diff: f64, row: usize, time: f64| {
        if slot.is_none_or(|(best, _, _)| diff < best) {
            *slot = Some((diff, row, time));
        }
    };

    for start in (0..total).step_by(block) {
        let rows: Vec<usize> = (start..start.saturating_add(block).min(total)).collect();
        let ants = load_i32_column(ptable, "ANTENNA_ID", &rows)?;
        let times = load_f64_column(ptable, "TIME", &rows)?;
        let intervals = load_f64_column(ptable, "INTERVAL", &rows)?;
        let tracking = load_bool_column(ptable, "TRACKING", &rows)?;
        for (idx, &row) in rows.iter().enumerate() {
            if ants[idx] != antid {
                continue;
            }
            let ptime = times[idx];
            let diff = (ptime - thetime).abs();
            if !diff.is_finite() {
                continue;
            }
            let half_int = intervals[idx] * 0.5;
            let in_half = half_int.is_finite() && half_int >= 0.0 && diff <= half_int;
            if tracking[idx] {
                if in_half {
                    update(&mut tracking_half, diff, row, ptime);
                    if diff == 0.0 {
                        break;
                    }
                }
                if diff <= 3.0 {
                    update(&mut tracking_3s, diff, row, ptime);
                }
            }
            if in_half {
                update(&mut any_half, diff, row, ptime);
            }
            if diff <= 3.0 {
                update(&mut any_3s, diff, row, ptime);
            }
        }
        if tracking_half.is_some_and(|(diff, _, _)| diff == 0.0) {
            break;
        }
    }

    tracking_half
        .or(tracking_3s)
        .or(any_half)
        .or(any_3s)
        .map(|(_, row, ptime)| (row, ptime))
        .ok_or_else(|| {
            FixplanetsError::InvalidInput(format!(
                "Cannot find any POINTING table rows for antenna {antid} within 3 seconds of TIME {thetime}"
            ))
        })
}

fn evaluate_pointing_direction(
    ptable: &Table,
    row: usize,
    pointing_time: f64,
    thetime: f64,
) -> Result<(f64, f64, usize), FixplanetsError> {
    let dir_arr = ptable.cell_accessor(row, "DIRECTION")?.array()?;
    let opt_scalar = |col: &str| -> Option<&ScalarValue> {
        ptable
            .schema()
            .is_some_and(|s| s.contains_column(col))
            .then(|| ptable.is_cell_defined(row, col).ok())
            .flatten()
            .filter(|&defined| defined)
            .and_then(|_| ptable.cell_accessor(row, col).ok())
            .and_then(|c| c.scalar().ok())
    };
    let order = match opt_scalar("NUM_POLY") {
        Some(ScalarValue::Int32(n)) => usize::try_from(*n).unwrap_or(0),
        _ => 0,
    };
    let time_origin = match opt_scalar("TIME_ORIGIN") {
        Some(ScalarValue::Float64(origin)) if origin.is_finite() => *origin,
        _ => pointing_time,
    };
    let [scale_lon, scale_lat] = direction_radians(ptable, "DIRECTION")?;
    let (lon, lat, used_order) = match dir_arr {
        ArrayValue::Float64(a) if a.shape() == [2] => (a[[0]], a[[1]], 0),
        ArrayValue::Float64(a)
            if a.shape().len() == 2 && a.shape()[0] == 2 && a.shape()[1] >= 1 =>
        {
            let terms = order.min(a.shape()[1] - 1);
            let (mut lon, mut lat) = (a[[0, 0]], a[[1, 0]]);
            if terms > 0 {
                let dt = thetime - time_origin;
                let mut power = 1.0;
                for k in 1..=terms {
                    power *= dt;
                    lon += a[[0, k]] * power;
                    lat += a[[1, k]] * power;
                }
            }
            (lon, lat, terms)
        }
        _ => {
            return Err(FixplanetsError::InvalidInput(
                "POINTING.DIRECTION must contain a Float64[2, ...] array".to_string(),
            ));
        }
    };
    let (lon_rad, lat_rad) = (lon * scale_lon, lat * scale_lat);
    if !lon_rad.is_finite() || !lat_rad.is_finite() {
        return Err(FixplanetsError::InvalidInput(format!(
            "POINTING.DIRECTION row {row} evaluated to a non-finite direction"
        )));
    }
    Ok((lon_rad, lat_rad, used_order))
}

fn resolve_reference_time(
    ms: &MeasurementSet,
    field_id: usize,
    reftime: &str,
) -> Result<f64, FixplanetsError> {
    let sel = MsSelection {
        field: Some(field_id.to_string()),
        ..MsSelection::default()
    };
    let rows = resolve_row_indices_with_grammar(ms, &sel, RowGrammar::Transform)?;
    if rows.is_empty() {
        return Err(FixplanetsError::InvalidInput(format!(
            "No MAIN rows found for field {field_id}"
        )));
    }
    let main = ms.main_table();
    let mode = reftime.trim().to_ascii_lowercase();
    if mode == "first" || mode.is_empty() {
        let first = load_f64_column(main, "TIME", &[rows[0]])?[0];
        if !first.is_finite() {
            return Err(FixplanetsError::InvalidInput(format!(
                "First MAIN TIME for field {field_id} is not finite"
            )));
        }
        return Ok(first);
    }
    if mode == "median" {
        let mut unflagged_times = Vec::new();
        for chunk in rows.chunks(block_size(rows.len(), 16)?) {
            let flags = load_bool_column(main, "FLAG_ROW", chunk)?;
            let times = load_f64_column(main, "TIME", chunk)?;
            for (flag, time) in flags.into_iter().zip(times) {
                if !flag && time.is_finite() {
                    unflagged_times.push(time);
                }
            }
        }
        if unflagged_times.is_empty() {
            return Err(FixplanetsError::InvalidInput(format!(
                "No unflagged MAIN rows found for field {field_id}"
            )));
        }
        let mid = unflagged_times.len() / 2;
        let (_, median, _) = unflagged_times.select_nth_unstable_by(mid, f64::total_cmp);
        return Ok(*median);
    }

    let parsed_s = parse_reftime_seconds(reftime)?;
    let (mut min_t, mut max_t) = (f64::INFINITY, f64::NEG_INFINITY);
    for chunk in rows.chunks(block_size(rows.len(), 8)?) {
        for t in load_f64_column(main, "TIME", chunk)? {
            min_t = min_t.min(t);
            max_t = max_t.max(t);
        }
    }
    if parsed_s >= min_t && parsed_s <= max_t {
        Ok(parsed_s)
    } else {
        Err(FixplanetsError::InvalidTime(format!(
            "GIVEN TIME {reftime} == {parsed_s} is not within the observation time ({min_t}s - {max_t}s)"
        )))
    }
}

fn parse_reftime_seconds(reftime: &str) -> Result<f64, FixplanetsError> {
    let invalid = || {
        FixplanetsError::InvalidTime(format!(
            "reftime parameter is not a valid date (e.g. YYYY/MM/DD/hh:mm:ss): {reftime}"
        ))
    };
    let q = Quantity::read(reftime).map_err(|_| invalid())?;
    let seconds = if q.unit().name().is_empty() {
        q.value()
    } else {
        let sec = Unit::new("s").expect("s unit");
        q.get_value_in(&sec).map_err(|_| invalid())?
    };
    if !seconds.is_finite() {
        return Err(invalid());
    }
    Ok(seconds)
}

fn write_field_direction_at_path(
    field_path: &Path,
    field_id: usize,
    ra_rad: f64,
    dec_rad: f64,
    new_ref: Option<DirectionRef>,
    clear_ephemeris: bool,
) -> Result<Option<String>, FixplanetsError> {
    let mut lock = TableWriteLock::acquire_to_reread(field_path, 0)?;
    let mut table = lock.open_table(TableOptions::new(field_path))?;
    let mut cols = vec!["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"];
    let mut needs_full_save = false;

    for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
        let [scale_lon, scale_lat] = direction_radians(&table, col)?;
        let ra_val = ra_rad / scale_lon;
        let dec_val = dec_rad / scale_lat;
        let ArrayValue::Float64(mut arr) = table.cell_accessor(field_id, col)?.array()?.clone()
        else {
            continue;
        };
        if arr.shape().len() != 2 || arr.shape()[0] != 2 || arr.shape()[1] == 0 {
            return Err(FixplanetsError::InvalidInput(format!(
                "FIELD.{col} row {field_id} has unexpected shape {:?}",
                arr.shape()
            )));
        }
        let is_fixed_shape = table.schema().and_then(|s| s.column(col)).is_some_and(|c| {
            matches!(
                c.column_type(),
                ColumnType::Array(ArrayShapeContract::Fixed { .. })
            )
        });
        if !is_fixed_shape && arr.shape()[1] > 1 {
            arr = ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![ra_val, dec_val])
                .expect("[2, 1] shape matches 2 elements");
            needs_full_save = true;
        } else {
            arr[[0, 0]] = ra_val;
            arr[[1, 0]] = dec_val;
            for k in 1..arr.shape()[1] {
                arr[[0, k]] = 0.0;
                arr[[1, k]] = 0.0;
            }
        }
        table
            .cell_accessor_mut(field_id, col)?
            .set(Value::Array(ArrayValue::Float64(arr)))?;
    }

    for (col, should_reset, value) in [
        ("NUM_POLY", true, 0i32),
        ("EPHEMERIS_ID", clear_ephemeris, -1i32),
    ] {
        if should_reset
            && table.schema().is_some_and(|s| s.contains_column(col))
            && table.is_cell_defined(field_id, col)?
            && let ScalarValue::Int32(cur) = table.cell_accessor(field_id, col)?.scalar()?
            && ((value == 0 && *cur != 0) || (value == -1 && *cur >= 0))
        {
            table
                .cell_accessor_mut(field_id, col)?
                .set(Value::Scalar(ScalarValue::Int32(value)))?;
            cols.push(col);
        }
    }

    let mut warning = None;
    let mut ref_cols = Vec::new();
    if let Some(target_ref) = new_ref {
        for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
            match TableMeasDesc::reconstruct(&table, col).map(|d| d.ref_desc().clone()) {
                Some(MeasRefDesc::VariableInt {
                    ref_column,
                    tab_ref_types,
                    tab_ref_codes,
                }) => {
                    let code = resolve_or_extend_var_int_ref(
                        &mut table,
                        col,
                        target_ref,
                        tab_ref_types,
                        tab_ref_codes,
                        &mut needs_full_save,
                    )?;
                    set_var_int_ref_cell(&mut table, field_id, &ref_column, code)?;
                    ref_cols.push(ref_column);
                }
                Some(MeasRefDesc::VariableString { ref_column }) => {
                    table
                        .cell_accessor_mut(field_id, &ref_column)?
                        .set(ScalarValue::String(target_ref.as_str().to_string()).into())?;
                    ref_cols.push(ref_column);
                }
                other if col == "PHASE_DIR" => {
                    let same = match other {
                        Some(MeasRefDesc::Fixed { refer }) => {
                            refer.eq_ignore_ascii_case(target_ref.as_str())
                        }
                        _ => target_ref == DirectionRef::J2000,
                    };
                    if !same {
                        warning = Some(
                            "PHASE_DIR is not a variable reference column. Will leave reference as is."
                                .to_string(),
                        );
                    }
                }
                _ => {}
            }
        }
    }
    cols.extend(ref_cols.iter().map(String::as_str));

    lock.record_write();
    if needs_full_save {
        table
            .prepare_write()
            .using_write_lock(Some(&lock))
            .save(measurement_set_table_options(field_path))?;
    } else {
        table
            .prepare_patch()?
            .using_write_lock(Some(&lock))
            .save_selected_rows(&cols, &[field_id])?;
    }
    lock.release()?;
    Ok(warning)
}

fn resolve_or_extend_var_int_ref(
    table: &mut Table,
    col: &str,
    target_ref: DirectionRef,
    mut tab_ref_types: Vec<String>,
    mut tab_ref_codes: Vec<i32>,
    needs_full_save: &mut bool,
) -> Result<i32, FixplanetsError> {
    if let Some(pos) = tab_ref_types
        .iter()
        .position(|name| name.eq_ignore_ascii_case(target_ref.as_str()))
        && let Some(&code) = tab_ref_codes.get(pos)
    {
        return Ok(code);
    }
    let bad = |msg: String| FixplanetsError::InvalidInput(msg);
    let preferred = target_ref.casacore_code();
    let code = if !tab_ref_codes.contains(&preferred) {
        preferred
    } else {
        tab_ref_codes
            .iter()
            .copied()
            .max()
            .unwrap_or(0)
            .checked_add(1)
            .ok_or_else(|| bad(format!("FIELD.{col} TabRefCodes overflow")))?
    };
    tab_ref_types.push(target_ref.as_str().to_string());
    tab_ref_codes.push(code);

    let mut col_kw = table
        .column_keywords(col)
        .cloned()
        .ok_or_else(|| bad(format!("FIELD.{col} missing keywords")))?;
    let Some(Value::Record(mut measinfo)) = col_kw.get("MEASINFO").cloned() else {
        return Err(bad(format!("FIELD.{col} missing MEASINFO record")));
    };
    measinfo.upsert(
        "TabRefTypes",
        Value::Array(ArrayValue::String(
            ndarray::Array1::from_vec(tab_ref_types).into_dyn(),
        )),
    );
    let codes_array = match measinfo.get("TabRefCodes") {
        Some(Value::Array(ArrayValue::UInt32(_))) => {
            let vals = tab_ref_codes
                .iter()
                .map(|&c| u32::try_from(c).map_err(|_| bad(format!("FIELD.{col} code {c} < 0"))))
                .collect::<Result<Vec<_>, _>>()?;
            ArrayValue::UInt32(ndarray::Array1::from_vec(vals).into_dyn())
        }
        Some(Value::Array(ArrayValue::Int64(_))) => {
            let vals: Vec<i64> = tab_ref_codes.iter().map(|&c| i64::from(c)).collect();
            ArrayValue::Int64(ndarray::Array1::from_vec(vals).into_dyn())
        }
        _ => ArrayValue::Int32(ndarray::Array1::from_vec(tab_ref_codes).into_dyn()),
    };
    measinfo.upsert("TabRefCodes", Value::Array(codes_array));
    col_kw.upsert("MEASINFO", Value::Record(measinfo));
    table.set_column_keywords(col, col_kw);
    *needs_full_save = true;
    Ok(code)
}

fn set_var_int_ref_cell(
    table: &mut Table,
    row: usize,
    ref_column: &str,
    code: i32,
) -> Result<(), FixplanetsError> {
    let dtype = table
        .schema()
        .and_then(|s| s.column(ref_column))
        .and_then(|c| c.data_type());
    let scalar = match dtype {
        Some(casa_core::PrimitiveType::UInt32) => {
            ScalarValue::UInt32(u32::try_from(code).map_err(|_| {
                FixplanetsError::InvalidInput(format!("negative ref code {code} for {ref_column}"))
            })?)
        }
        Some(casa_core::PrimitiveType::Int64) => ScalarValue::Int64(i64::from(code)),
        _ => ScalarValue::Int32(code),
    };
    table
        .cell_accessor_mut(row, ref_column)?
        .set(scalar.into())?;
    Ok(())
}

fn update_source_direction_entry(
    source_path: &Path,
    source_id: Option<i32>,
    planet_name: &str,
    target_dir: &MDirection,
    field_time_s: Option<f64>,
    time_ref: EpochRef,
) -> Result<(), FixplanetsError> {
    let mut lock = TableWriteLock::acquire_to_reread(source_path, 0)?;
    let mut table = lock.open_table(TableOptions::new(source_path))?;
    let has_source_id = table
        .schema()
        .is_some_and(|s| s.contains_column("SOURCE_ID"));

    let mut matching_rows: Vec<usize> = match source_id.filter(|_| has_source_id) {
        Some(wanted) => (0..table.row_count())
            .filter(|&row| {
                matches!(
                    table.cell_accessor(row, "SOURCE_ID").and_then(|c| c.scalar().cloned()),
                    Ok(ScalarValue::Int32(id)) if id == wanted
                )
            })
            .collect(),
        None => Vec::new(),
    };
    if matching_rows.is_empty() {
        for row in 0..table.row_count() {
            if let ScalarValue::String(name) = table.cell_accessor(row, "NAME")?.scalar()?
                && name == planet_name
            {
                matching_rows.push(row);
            }
        }
    }

    let [scale_lon, scale_lat] = direction_radians(&table, "DIRECTION")?;
    let mut changed = false;
    for row in matching_rows {
        let converted = convert_for_source_row(&table, row, target_dir, field_time_s, time_ref)?;
        let (ra_rad, dec_rad) = converted.as_angles();
        let (ra_val, dec_val) = (ra_rad / scale_lon, dec_rad / scale_lat);
        let ArrayValue::Float64(mut arr) = table.cell_accessor(row, "DIRECTION")?.array()?.clone()
        else {
            continue;
        };
        let updated = match arr.shape() {
            [2] => {
                (arr[[0]], arr[[1]]) = (ra_val, dec_val);
                true
            }
            [2, n] if *n >= 1 => {
                (arr[[0, 0]], arr[[1, 0]]) = (ra_val, dec_val);
                true
            }
            _ => false,
        };
        if updated {
            table
                .cell_accessor_mut(row, "DIRECTION")?
                .set(Value::Array(ArrayValue::Float64(arr)))?;
            changed = true;
        }
    }
    if changed {
        lock.record_write();
        // SOURCE may carry a Record column (SOURCE_MODEL); save whole small table under lock.
        table
            .prepare_write()
            .using_write_lock(Some(&lock))
            .save(measurement_set_table_options(source_path))?;
    }
    lock.release()?;
    Ok(())
}

fn convert_for_source_row(
    source_table: &Table,
    row: usize,
    target_dir: &MDirection,
    field_time_s: Option<f64>,
    time_ref: EpochRef,
) -> Result<MDirection, FixplanetsError> {
    // Solar-system labels store offset coordinates directly rather than
    // converting a planetary ephemeris into SOURCE's frame.
    if target_dir.refer().casacore_code() >= 32 {
        return Ok(target_dir.clone());
    }
    let source_ref = resolve_direction_reference(source_table, "SOURCE", "DIRECTION", row)
        .unwrap_or(DirectionRef::J2000);
    if source_ref == target_dir.refer() || source_ref.casacore_code() >= 32 {
        return Ok(target_dir.clone());
    }
    let mut frame = MeasFrame::new();
    if let Some(time_s) = field_time_s.filter(|t| t.is_finite()) {
        frame = frame.with_epoch(MEpoch::from_mjd_seconds(time_s, time_ref));
    }
    if let Ok(measures) = open_measures_runtime() {
        frame = frame.with_measures(measures);
    }
    Ok(target_dir.convert_to(source_ref, &frame)?)
}

#[cfg(test)]
fn update_source_direction_at_path(
    source_path: &Path,
    planet_name: &str,
    ra_rad: f64,
    dec_rad: f64,
) -> Result<(), FixplanetsError> {
    let dir = MDirection::from_angles(ra_rad, dec_rad, DirectionRef::J2000);
    update_source_direction_entry(source_path, None, planet_name, &dir, None, EpochRef::UTC)
}

fn existing_field_ephemeris_warning(
    ms: &MeasurementSet,
    field_id: usize,
) -> Result<Option<String>, FixplanetsError> {
    let Some(ephem_id) = ms.field()?.ephemeris_id(field_id)? else {
        return Ok(None);
    };
    if ephem_id < 0 {
        return Ok(None);
    }
    let field_path =
        MeasurementSet::linked_subtable_paths_strict(ms.main_table(), SubtableId::Field)?
            .into_iter()
            .next()
            .ok_or_else(|| MsError::MissingSubtable("FIELD".into()))?;
    let prefix = format!("EPHEM{ephem_id}_");
    if let Ok(entries) = std::fs::read_dir(&field_path) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with(&prefix) {
                return Ok(Some(entry.path().display().to_string()));
            }
        }
    }
    Ok(Some(format!("EPHEM{ephem_id}")))
}

fn sanitize_ephem_name(name: &str) -> String {
    name.chars()
        .map(|c| {
            if c.is_ascii_alphanumeric() || matches!(c, '-' | '+' | '_' | '.') {
                c
            } else {
                '_'
            }
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn extract_small_ms(dir: &Path) -> PathBuf {
        let archive =
            Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/mssel_test_small.ms.tgz");
        tar::Archive::new(flate2::read::GzDecoder::new(
            std::fs::File::open(archive).unwrap(),
        ))
        .unpack(dir)
        .unwrap();
        dir.join("mssel_test_small.ms")
    }

    #[test]
    fn fixplanets_sets_j2000_and_solar_system_direction_and_refuses_b1950_or_mime() {
        let Ok(_) = open_measures_runtime() else {
            return;
        };
        let tmp = tempfile::tempdir().unwrap();
        let vis = extract_small_ms(tmp.path());

        // Empty field returns zero updated fields without error
        let empty = apply_fixplanets(&FixplanetsRequest {
            vis: vis.clone(),
            ..FixplanetsRequest::default()
        })
        .unwrap();
        assert!(empty.updated_fields.is_empty());

        let req = |dir: &str, fixuvw: bool| FixplanetsRequest {
            vis: vis.clone(),
            field: "0".into(),
            fixuvw,
            direction: dir.into(),
            ..FixplanetsRequest::default()
        };

        // B1950 is refused cleanly
        let err = apply_fixplanets(&req("B1950 0h0m0s 0d0m0s", false)).unwrap_err();
        assert!(err.to_string().contains("J2000 and solar system"));

        // Plain text file (MIME) is refused cleanly
        let mime = tmp.path().join("titan.eml");
        std::fs::write(&mime, "dummy").unwrap();
        let err_mime = apply_fixplanets(&req(&mime.to_string_lossy(), false)).unwrap_err();
        assert!(
            err_mime
                .to_string()
                .contains("Use of the JPL-Horizons MIME format file is deprecated")
        );

        // Set J2000 + fixuvw=True
        let orig_ms = MeasurementSet::open(&vis).unwrap();
        let orig_uvw = crate::selection::load_uvw_column(orig_ms.main_table(), &[0]).unwrap()[0];
        drop(orig_ms);

        let res = apply_fixplanets(&req("J2000 19h30m00 -40d00m00", true)).unwrap();
        assert_eq!(res.updated_fields, vec![0]);
        assert!(res.uvw_rows_updated > 0);

        let ms_after = MeasurementSet::open(&vis).unwrap();
        let dir = ms_after.metadata_field_direction(0, false, None).unwrap();
        assert_eq!(dir.direction.refer(), DirectionRef::J2000);
        let new_uvw = crate::selection::load_uvw_column(ms_after.main_table(), &[0]).unwrap()[0];
        assert!((new_uvw[0] - orig_uvw[0]).abs() > 1.0);

        // Set solar-system body SATURN + fixuvw=True
        drop(ms_after);
        let saturn = apply_fixplanets(&req("SATURN 0h0m0s 0d0m0s", true)).unwrap();
        assert_eq!(saturn.updated_fields, vec![0]);
        let ms_sat = MeasurementSet::open(&vis).unwrap();
        assert_eq!(
            resolve_direction_reference(ms_sat.field().unwrap().table(), "FIELD", "PHASE_DIR", 0)
                .unwrap(),
            DirectionRef::SATURN
        );

        // Saving SOURCE with a SOURCE_MODEL Record column succeeds via full-table save.
        drop(ms_sat);
        let src_dir = tmp.path().join("src_rec");
        let schema = casa_tables::TableSchema::new(vec![
            casa_tables::ColumnSchema::scalar("NAME", casa_core::PrimitiveType::String),
            casa_tables::ColumnSchema::array_fixed(
                "DIRECTION",
                casa_core::PrimitiveType::Float64,
                vec![2],
            ),
            casa_tables::ColumnSchema::record("SOURCE_MODEL"),
        ])
        .unwrap();
        let mut src_tbl = Table::with_schema(schema);
        src_tbl
            .add_row(casa_core::RecordValue::new(vec![
                casa_core::RecordField::new(
                    "DIRECTION",
                    Value::Array(ArrayValue::Float64(ndarray::arr1(&[0.0, 0.0]).into_dyn())),
                ),
                casa_core::RecordField::new("NAME", ScalarValue::String("Planet".into()).into()),
                casa_core::RecordField::new("SOURCE_MODEL", Value::Record(Default::default())),
            ]))
            .unwrap();
        src_tbl.save(TableOptions::new(&src_dir)).unwrap();
        update_source_direction_at_path(&src_dir, "Planet", 1.25, -0.5).unwrap();
        let arr = f64_cell(
            &Table::open(TableOptions::new(&src_dir)).unwrap(),
            0,
            "DIRECTION",
        );
        assert!((arr[0] - 1.25).abs() < 1e-12 && (arr[1] + 0.5).abs() < 1e-12);
    }

    fn set_cell(t: &mut Table, row: usize, col: &str, value: Value) {
        t.cell_accessor_mut(row, col).unwrap().set(value).unwrap();
    }

    fn f64_cell(t: &Table, row: usize, col: &str) -> ArrayD<f64> {
        let ArrayValue::Float64(arr) = t.cell_accessor(row, col).unwrap().array().unwrap() else {
            panic!("expected Float64 array in {col}");
        };
        arr.clone()
    }

    #[test]
    fn f1_f4_f6_poly_reset_invalid_ephem_no_partial_write_comet_and_parsing() {
        let tmp = tempfile::tempdir().unwrap();
        let vis = extract_small_ms(tmp.path());
        assert!(matches!(
            parse_direction_spec("J2000   19h30m00\t-40d00m00"),
            Ok(ParsedDirection::Fixed(_))
        ));
        assert!(parse_direction_spec("J2000 1e400rad 0deg").is_err());
        assert!(parse_reftime_seconds("1e400").is_err());
        let req = |dir: &str| FixplanetsRequest {
            vis: vis.clone(),
            field: "0".into(),
            direction: dir.into(),
            ..FixplanetsRequest::default()
        };
        assert!(apply_fixplanets(&req("COMET 0h0m0s 0d0m0s")).is_err());

        // Set NUM_POLY=1 with nonzero drift on FIELD row 0.
        let field_path = vis.join("FIELD");
        let mut ft = Table::open(TableOptions::new(&field_path)).unwrap();
        let poly = ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![0.4, 1e-3, -0.3, -2e-3]).unwrap();
        for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
            set_cell(
                &mut ft,
                0,
                col,
                Value::Array(ArrayValue::Float64(poly.clone())),
            );
        }
        set_cell(&mut ft, 0, "NUM_POLY", ScalarValue::Int32(1).into());
        ft.save(TableOptions::new(&field_path)).unwrap();

        // F4: invalid ephemeris dir must error WITHOUT zeroing FIELD.PHASE_DIR.
        let bad_ephem = tmp.path().join("not_an_ephem");
        std::fs::create_dir_all(&bad_ephem).unwrap();
        assert!(apply_fixplanets(&req(&bad_ephem.to_string_lossy())).is_err());
        let ft_bad = Table::open(TableOptions::new(&field_path)).unwrap();
        assert!((f64_cell(&ft_bad, 0, "PHASE_DIR")[[0, 0]] - 0.4).abs() < 1e-12);
        drop(ft_bad);

        // F1: fixing direction resets NUM_POLY to 0 and drops higher-order drift terms.
        apply_fixplanets(&req("J2000 1.2rad -0.5rad")).unwrap();
        let after = MeasurementSet::open(&vis).unwrap();
        assert_eq!(after.field().unwrap().num_poly(0).unwrap(), 0);
        assert_eq!(
            f64_cell(after.field().unwrap().table(), 0, "PHASE_DIR").shape(),
            &[2, 1]
        );
        let t_later =
            MEpoch::from_mjd_seconds(after.field().unwrap().time(0).unwrap() + 1e5, EpochRef::UTC);
        let (ra, dec) = after
            .metadata_field_direction(0, false, Some(&t_later))
            .unwrap()
            .direction
            .as_angles();
        assert!((ra - 1.2).abs() < 1e-12 && (dec + 0.5).abs() < 1e-12);

        // F6: EPHEM1_ prefix must not match EPHEM10_Mars.tab.
        std::fs::create_dir_all(field_path.join("EPHEM10_Mars.tab")).unwrap();
        let mut ft2 = Table::open(TableOptions::new(&field_path)).unwrap();
        if !ft2
            .schema()
            .is_some_and(|s| s.contains_column("EPHEMERIS_ID"))
        {
            let col =
                casa_tables::ColumnSchema::scalar("EPHEMERIS_ID", casa_core::PrimitiveType::Int32);
            ft2.add_column(col, Some(ScalarValue::Int32(1).into()))
                .unwrap();
        } else {
            set_cell(&mut ft2, 0, "EPHEMERIS_ID", ScalarValue::Int32(1).into());
        }
        ft2.save(TableOptions::new(&field_path)).unwrap();
        let ms_ephem = MeasurementSet::open(&vis).unwrap();
        assert_eq!(
            existing_field_ephemeris_warning(&ms_ephem, 0)
                .unwrap()
                .as_deref(),
            Some("EPHEM1")
        );
    }

    #[test]
    fn f2_f3_f5_pointing_poly_closest_median_and_varref_updates() {
        use casa_core::{PrimitiveType as Pt, RecordField as Rf, RecordValue as Rv};
        use casa_tables::{ColumnSchema as Cs, TableSchema as Ts};
        let tmp = tempfile::tempdir().unwrap();

        // F2: POINTING row-major NUM_POLY=1 evaluation + closest-row selection.
        let p_dir = tmp.path().join("POINTING");
        let cols = vec![
            Cs::scalar("ANTENNA_ID", Pt::Int32),
            Cs::scalar("TIME", Pt::Float64),
            Cs::scalar("INTERVAL", Pt::Float64),
            Cs::scalar("TIME_ORIGIN", Pt::Float64),
            Cs::scalar("NUM_POLY", Pt::Int32),
            Cs::scalar("TRACKING", Pt::Bool),
            Cs::array_variable("DIRECTION", Pt::Float64, Some(2)),
        ];
        let mut pt = Table::with_schema(Ts::new(cols).unwrap());
        for (time, vals) in [
            (1002.5, [1.0, 0.01, 0.5, -0.02]),
            (1000.2, [2.0, 0.1, 0.8, 0.05]),
        ] {
            let d = ArrayD::from_shape_vec(IxDyn(&[2, 2]), vals.to_vec()).unwrap();
            let row = vec![
                Rf::new("ANTENNA_ID", ScalarValue::Int32(0).into()),
                Rf::new("TIME", ScalarValue::Float64(time).into()),
                Rf::new("INTERVAL", ScalarValue::Float64(0.0).into()),
                Rf::new("TIME_ORIGIN", ScalarValue::Float64(1000.0).into()),
                Rf::new("NUM_POLY", ScalarValue::Int32(1).into()),
                Rf::new("TRACKING", ScalarValue::Bool(true).into()),
                Rf::new("DIRECTION", Value::Array(ArrayValue::Float64(d))),
            ];
            pt.add_row(Rv::new(row)).unwrap();
        }
        pt.save(TableOptions::new(&p_dir)).unwrap();
        let pt_open = Table::open(TableOptions::new(&p_dir)).unwrap();
        let (row, ptime) = find_pointing_row(&pt_open, 0, 1000.3).unwrap();
        assert_eq!(row, 1);
        let (lon, lat, ord) = evaluate_pointing_direction(&pt_open, row, ptime, 1000.3).unwrap();
        assert_eq!(ord, 1);
        assert!((lon - 2.03).abs() < 1e-12 && (lat - 0.815).abs() < 1e-12);

        // F3: unsorted MAIN.TIME -> median must sort before picking middle.
        let vis = extract_small_ms(tmp.path());
        let mut main_tbl = Table::open(TableOptions::new(&vis)).unwrap();
        let nrows = main_tbl.row_count();
        let mut expected_times = Vec::new();
        for r in 0..nrows {
            let t = 5e9 + (((r * 7) % nrows) as f64) * 10.0;
            set_cell(&mut main_tbl, r, "TIME", ScalarValue::Float64(t).into());
            set_cell(
                &mut main_tbl,
                r,
                "FLAG_ROW",
                ScalarValue::Bool(false).into(),
            );
            set_cell(&mut main_tbl, r, "FIELD_ID", ScalarValue::Int32(0).into());
            expected_times.push(t);
        }
        main_tbl.save(TableOptions::new(&vis)).unwrap();
        expected_times.sort_by(f64::total_cmp);
        let ms = MeasurementSet::open(&vis).unwrap();
        assert_eq!(
            resolve_reference_time(&ms, 0, "median").unwrap(),
            expected_times[nrows / 2]
        );

        // F5: VariableInt missing SATURN extends TabRefTypes/TabRefCodes.
        let field_path = vis.join("FIELD");
        let mut ft = Table::open(TableOptions::new(&field_path)).unwrap();
        let mut kw = ft.column_keywords("PHASE_DIR").cloned().unwrap();
        if let Some(Value::Record(mut mi)) = kw.get("MEASINFO").cloned() {
            mi.upsert(
                "TabRefTypes",
                Value::Array(ArrayValue::String(
                    ndarray::arr1(&["J2000".to_string()]).into_dyn(),
                )),
            );
            mi.upsert(
                "TabRefCodes",
                Value::Array(ArrayValue::Int32(ndarray::arr1(&[0i32]).into_dyn())),
            );
            kw.upsert("MEASINFO", Value::Record(mi));
            ft.set_column_keywords("PHASE_DIR", kw);
        }
        ft.save(TableOptions::new(&field_path)).unwrap();
        write_field_direction_at_path(&field_path, 0, 0.0, 0.0, Some(DirectionRef::SATURN), true)
            .unwrap();
        let ft_after = Table::open(TableOptions::new(&field_path)).unwrap();
        assert_eq!(
            resolve_direction_reference(&ft_after, "FIELD", "PHASE_DIR", 0).unwrap(),
            DirectionRef::SATURN
        );

        // F5: 2D [2, 1] SOURCE.DIRECTION updates cleanly.
        let src2d = tmp.path().join("src_2d");
        let st_cols = vec![
            Cs::scalar("NAME", Pt::String),
            Cs::array_fixed("DIRECTION", Pt::Float64, vec![2, 1]),
        ];
        let mut st = Table::with_schema(Ts::new(st_cols).unwrap());
        let z2d = ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![0.0, 0.0]).unwrap();
        st.add_row(Rv::new(vec![
            Rf::new("NAME", ScalarValue::String("Planet".into()).into()),
            Rf::new("DIRECTION", Value::Array(ArrayValue::Float64(z2d))),
        ]))
        .unwrap();
        st.save(TableOptions::new(&src2d)).unwrap();
        update_source_direction_at_path(&src2d, "Planet", 1.1, -0.2).unwrap();
        let d2 = f64_cell(
            &Table::open(TableOptions::new(&src2d)).unwrap(),
            0,
            "DIRECTION",
        );
        assert!((d2[[0, 0]] - 1.1).abs() < 1e-12 && (d2[[1, 0]] + 0.2).abs() < 1e-12);
    }
}
