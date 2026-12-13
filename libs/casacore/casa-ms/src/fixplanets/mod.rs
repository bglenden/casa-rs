// SPDX-License-Identifier: LGPL-3.0-or-later
//! Fix `FIELD`, `SOURCE`, and optionally `MAIN.UVW` directions (`fixplanets`).

use std::collections::{BTreeMap, BTreeSet};
use std::path::{Path, PathBuf};

use casa_core::measures::direction::{DirectionRef, MDirection};
use casa_core::measures::{EpochRef, MEpoch, MPosition, MeasFrame};
use casa_core::quanta::{Quantity, Unit};
use casa_core::{ArrayValue, ScalarValue, Value};
use casa_measures::table_measures::{MeasRefDesc, TableMeasDesc};
use casa_tables::{Table, TableOptions, TableWriteLock};
use thiserror::Error;

use crate::derived::engine::{
    RecalculateUvwOptions, recalculate_ms_uvw, resolve_direction_reference,
};
use crate::ms::measurement_set_table_options;
use crate::selection::columns::{load_bool_column, load_f64_column, load_i32_column};
use crate::selection::{RowGrammar, resolve_row_indices_with_grammar};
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
    if let Some(subms_paths) = Table::concatenated_source_paths(&request.vis)?
        && !subms_paths.is_empty()
    {
        return apply_fixplanets_mms(request, &subms_paths);
    }
    apply_fixplanets_plain(request)
}

fn apply_fixplanets_mms(
    request: &FixplanetsRequest,
    subms_paths: &[PathBuf],
) -> Result<FixplanetsReport, FixplanetsError> {
    let ms = MeasurementSet::open(&request.vis)?;
    let field_ids = resolve_fixplanets_fields(&ms, &request.field)?;
    let mut report = FixplanetsReport::default();
    if field_ids.is_empty() {
        report
            .warnings
            .push("Field selection returned zero results.".to_string());
        return Ok(report);
    }

    let parsed = parse_direction_spec(request.direction.trim())?;
    let resolved_sub_requests: Vec<(usize, String, FixplanetsRequest)> = match &parsed {
        ParsedDirection::Pointing => {
            // Compute pointing direction once from the full MMS POINTING table
            // so all sub-MSs and the top-level FIELD agree on reftime/median.
            let mut items = Vec::with_capacity(field_ids.len());
            for &fid in &field_ids {
                let fld = usize::try_from(fid).map_err(|_| {
                    FixplanetsError::InvalidInput(format!("negative FIELD_ID {fid}"))
                })?;
                let planet_name = ms.field()?.name(fld)?;
                let dir = resolve_pointing_direction(&ms, fld, &request.refant, &request.reftime)?;
                let (ra, dec) = dir.as_angles();
                let top_field = request.vis.join("FIELD");
                if top_field.is_dir() {
                    write_field_direction_at_path(
                        &top_field,
                        fld,
                        ra,
                        dec,
                        Some(DirectionRef::J2000),
                        true,
                    )?;
                }
                let top_source = request.vis.join("SOURCE");
                if top_source.is_dir() {
                    update_source_direction_at_path(&top_source, &planet_name, ra, dec)?;
                }
                let fixed_dir = format!("J2000 {:.16}rad {:.16}rad", ra, dec);
                items.push((fid, fixed_dir));
            }
            items
                .into_iter()
                .map(|(fid, fixed_dir)| {
                    (
                        fid as usize,
                        fixed_dir.clone(),
                        FixplanetsRequest {
                            vis: PathBuf::new(),
                            field: fid.to_string(),
                            fixuvw: request.fixuvw,
                            direction: fixed_dir,
                            refant: request.refant.clone(),
                            reftime: request.reftime.clone(),
                        },
                    )
                })
                .collect()
        }
        _ => vec![(
            0,
            request.direction.clone(),
            FixplanetsRequest {
                vis: PathBuf::new(),
                field: request.field.clone(),
                fixuvw: request.fixuvw,
                direction: request.direction.clone(),
                refant: request.refant.clone(),
                reftime: request.reftime.clone(),
            },
        )],
    };
    drop(ms);

    let mut total_uvw = 0usize;
    let mut updated_fields = BTreeSet::new();
    let mut first_warnings = None;
    for subms in subms_paths {
        for (_, _, sub_req_tmpl) in &resolved_sub_requests {
            let mut sub_req = sub_req_tmpl.clone();
            sub_req.vis = subms.clone();
            let sub_rep = apply_fixplanets_plain(&sub_req)?;
            total_uvw += sub_rep.uvw_rows_updated;
            updated_fields.extend(sub_rep.updated_fields);
            if first_warnings.is_none() {
                first_warnings = Some(sub_rep.warnings);
            }
        }
    }

    if !matches!(parsed, ParsedDirection::Pointing) {
        let top_field = request.vis.join("FIELD");
        if top_field.is_dir() {
            let src_field = subms_paths[0].join("FIELD");
            if src_field.is_dir() {
                sync_directory_table_tree(&src_field, &top_field)?;
            }
        }
        let top_source = request.vis.join("SOURCE");
        if top_source.is_dir() {
            let src_source = subms_paths[0].join("SOURCE");
            if src_source.is_dir() {
                sync_directory_table_tree(&src_source, &top_source)?;
            }
        }
    }

    report.updated_fields = updated_fields.into_iter().collect();
    report.uvw_rows_updated = total_uvw;
    if let Some(w) = first_warnings {
        report.warnings = w;
    }
    Ok(report)
}

fn sync_directory_table_tree(src: &Path, dst: &Path) -> Result<(), FixplanetsError> {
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

fn apply_fixplanets_plain(
    request: &FixplanetsRequest,
) -> Result<FixplanetsReport, FixplanetsError> {
    let ms = MeasurementSet::open(&request.vis)?;
    let field_ids = resolve_fixplanets_fields(&ms, &request.field)?;
    let mut report = FixplanetsReport::default();
    if field_ids.is_empty() {
        report
            .warnings
            .push("Field selection returned zero results.".to_string());
        return Ok(report);
    }

    let parsed = parse_direction_spec(request.direction.trim())?;
    let mut uvw_overrides = BTreeMap::new();

    for &fid in &field_ids {
        let fld = usize::try_from(fid)
            .map_err(|_| FixplanetsError::InvalidInput(format!("negative FIELD_ID {fid}")))?;
        let planet_name = ms.field()?.name(fld)?;

        match &parsed {
            ParsedDirection::Pointing => {
                let dir = resolve_pointing_direction(&ms, fld, &request.refant, &request.reftime)?;
                let (ra, dec) = dir.as_angles();
                write_field_direction(&request.vis, fld, ra, dec, Some(DirectionRef::J2000), true)?;
                update_source_direction(&request.vis, &planet_name, ra, dec)?;
            }
            ParsedDirection::Fixed(dir) => {
                let (ra, dec) = dir.as_angles();
                let target_ref = dir.refer();
                if target_ref != DirectionRef::J2000 && target_ref.casacore_code() < 32 {
                    return Err(FixplanetsError::InvalidInput(
                        "*** Error when interpreting parameter 'direction':\n presently only J2000 and solar system objects are supported."
                            .to_string(),
                    ));
                }
                let warn =
                    write_field_direction(&request.vis, fld, ra, dec, Some(target_ref), true)?;
                if let Some(msg) = warn {
                    report.warnings.push(msg);
                }
                if target_ref.casacore_code() >= 32 {
                    uvw_overrides.insert(fld, dir.clone());
                }
                update_source_direction(&request.vis, &planet_name, ra, dec)?;
            }
            ParsedDirection::Ephemeris(ephem_path) => {
                if let Some(existing) = existing_field_ephemeris_warning(&ms, fld)? {
                    report.warnings.push(format!(
                        "Will replace existing ephemeris table {existing} in the MS with {}. \
                         Ephemeris tables attached in the MS are assumed to be the ones used by \
                         the correlator and attaching a different ephemeris table may lead to \
                         scientifically wrong results.",
                        ephem_path.display()
                    ));
                }
                write_field_direction(&request.vis, fld, 0.0, 0.0, None, false)?;
                let sanitized = sanitize_ephem_name(&planet_name);
                let abs_ephem = ephem_path
                    .canonicalize()
                    .unwrap_or_else(|_| ephem_path.clone());
                let field_sel = fid.to_string();
                let mut held = BTreeMap::new();
                let mut reads = BTreeMap::new();
                let reopened_main = Table::open(TableOptions::new(&request.vis))?;
                let req = ToolEphemeris {
                    id: -1,
                    source: &abs_ephem,
                    source_name: &request.direction,
                    comment: &sanitized,
                    field: &field_sel,
                    writable: true,
                };
                if !add_tool_ephemeris(&reopened_main, &req, &mut held, &mut reads)? {
                    return Err(FixplanetsError::InvalidInput(format!(
                        "failed to attach ephemeris table {}",
                        ephem_path.display()
                    )));
                }
                for lock in held.into_values() {
                    lock.release()?;
                }
                drop(reads);
                let updated_ms = MeasurementSet::open(&request.vis)?;
                let nominal = updated_ms.metadata_field_direction(fld, false, None)?;
                let (ra, dec) = nominal.direction.as_angles();
                update_source_direction(&request.vis, &planet_name, ra, dec)?;
            }
        }
        report.updated_fields.push(fid);
    }
    drop(ms);

    if request.fixuvw {
        let uvw_rows = recalculate_ms_uvw(
            &request.vis,
            &RecalculateUvwOptions {
                fields: Some(field_ids),
                target_ref: Some(DirectionRef::J2000),
                reuse: false,
                update_field_directions: false,
                field_direction_overrides: uvw_overrides,
            },
        )?;
        report.uvw_rows_updated = uvw_rows;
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
    let parts: Vec<&str> = direction.split(' ').collect();
    if parts.len() == 1 {
        let path = Path::new(parts[0]);
        if path.exists() {
            if path.is_file() {
                return Err(FixplanetsError::InvalidInput(
                    "*** Error when interpreting parameter 'direction':\n  \
                     A file is given. Use of the JPL-Horizons MIME format file is deprecated."
                        .to_string(),
                ));
            }
            return Ok(ParsedDirection::Ephemeris(path.to_path_buf()));
        }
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
    if unit.is_empty() {
        return Ok(q.value());
    }
    if let Ok(radians) = q.get_value_in(&rad) {
        return Ok(radians);
    }
    let sec = Unit::new("s").expect("s unit");
    if let Ok(seconds) = q.get_value_in(&sec) {
        return Ok(seconds * (std::f64::consts::TAU / 86_400.0));
    }
    Err(FixplanetsError::InvalidInput(format!(
        "*** Error 'angle quantity has incompatible unit {unit}' when interpreting parameter 'direction': "
    )))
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

    let chosen_row = find_pointing_row(ptable, antid, thetime)?;
    let dir_arr = ptable.cell_accessor(chosen_row, "DIRECTION")?.array()?;
    let (az_rad, el_rad) = extract_dir_pair(dir_arr)?;
    let dir_ref = resolve_direction_reference(ptable, "POINTING", "DIRECTION", chosen_row)
        .unwrap_or(DirectionRef::AZELGEO);
    let source_dir = MDirection::from_angles(az_rad, el_rad, dir_ref);
    let epoch = MEpoch::from_mjd_seconds(thetime, EpochRef::UTC);
    let measures = open_measures_runtime()?;
    let frame = MeasFrame::new()
        .with_epoch(epoch)
        .with_position(mpos)
        .with_measures(measures);
    Ok(source_dir.convert_to(DirectionRef::J2000, &frame)?)
}

fn find_pointing_row(ptable: &Table, antid: i32, thetime: f64) -> Result<usize, FixplanetsError> {
    let total = ptable.row_count();
    let plan = MsSelectionIoBudget::from_system_memory(1, 32, None)
        .and_then(|b| MsReadPlan::new(total, b))
        .map_err(|e| FixplanetsError::InvalidInput(e.to_string()))?;
    let block = plan.rows_per_block.clamp(1, 32_768);

    let mut tracking_half: Option<usize> = None;
    let mut tracking_3s: Option<usize> = None;
    let mut any_half: Option<usize> = None;
    let mut any_3s: Option<usize> = None;

    for start in (0..total).step_by(block) {
        let end = start.saturating_add(block).min(total);
        let rows: Vec<usize> = (start..end).collect();
        let ants = load_i32_column(ptable, "ANTENNA_ID", &rows)?;
        let times = load_f64_column(ptable, "TIME", &rows)?;
        let intervals = load_f64_column(ptable, "INTERVAL", &rows)?;
        let tracking = load_bool_column(ptable, "TRACKING", &rows)?;
        for (idx, &row) in rows.iter().enumerate() {
            if ants[idx] != antid {
                continue;
            }
            let diff = (times[idx] - thetime).abs();
            let half_int = intervals[idx] * 0.5;
            if tracking[idx] {
                if tracking_half.is_none() && diff <= half_int {
                    tracking_half = Some(row);
                    break;
                }
                if tracking_3s.is_none() && diff <= 3.0 {
                    tracking_3s = Some(row);
                }
            }
            if any_half.is_none() && diff <= half_int {
                any_half = Some(row);
            }
            if any_3s.is_none() && diff <= 3.0 {
                any_3s = Some(row);
            }
        }
        if tracking_half.is_some() {
            break;
        }
    }

    tracking_half
        .or(tracking_3s)
        .or(any_half)
        .or(any_3s)
        .ok_or_else(|| {
            FixplanetsError::InvalidInput(format!(
                "Cannot find any POINTING table rows for antenna {antid} within 3 seconds of TIME {thetime}"
            ))
        })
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
        return Ok(first);
    }
    if mode == "median" {
        let mut unflagged_times = Vec::new();
        let plan = MsSelectionIoBudget::from_system_memory(1, 16, None)
            .and_then(|b| MsReadPlan::new(rows.len(), b))
            .map_err(|e| FixplanetsError::InvalidInput(e.to_string()))?;
        for chunk in rows.chunks(plan.rows_per_block.clamp(1, 32_768)) {
            let flags = load_bool_column(main, "FLAG_ROW", chunk)?;
            let times = load_f64_column(main, "TIME", chunk)?;
            for (flag, time) in flags.into_iter().zip(times) {
                if !flag {
                    unflagged_times.push(time);
                }
            }
        }
        if unflagged_times.is_empty() {
            return Err(FixplanetsError::InvalidInput(format!(
                "No unflagged MAIN rows found for field {field_id}"
            )));
        }
        return Ok(unflagged_times[unflagged_times.len() / 2]);
    }

    let parsed_s = parse_reftime_seconds(reftime)?;
    let mut min_t = f64::INFINITY;
    let mut max_t = f64::NEG_INFINITY;
    let plan = MsSelectionIoBudget::from_system_memory(1, 8, None)
        .and_then(|b| MsReadPlan::new(rows.len(), b))
        .map_err(|e| FixplanetsError::InvalidInput(e.to_string()))?;
    for chunk in rows.chunks(plan.rows_per_block.clamp(1, 32_768)) {
        let times = load_f64_column(main, "TIME", chunk)?;
        for t in times {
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
    let q = Quantity::read(reftime).map_err(|_| {
        FixplanetsError::InvalidTime(format!(
            "reftime parameter is not a valid date (e.g. YYYY/MM/DD/hh:mm:ss): {reftime}"
        ))
    })?;
    if q.unit().name().is_empty() {
        return Ok(q.value());
    }
    let sec = Unit::new("s").expect("s unit");
    q.get_value_in(&sec).map_err(|_| {
        FixplanetsError::InvalidTime(format!(
            "reftime parameter is not a valid date (e.g. YYYY/MM/DD/hh:mm:ss): {reftime}"
        ))
    })
}

fn extract_dir_pair(arr: &ArrayValue) -> Result<(f64, f64), FixplanetsError> {
    match arr {
        ArrayValue::Float64(a) if a.len() >= 2 => {
            let mut it = a.iter().copied();
            Ok((it.next().unwrap(), it.next().unwrap()))
        }
        _ => Err(FixplanetsError::InvalidInput(
            "POINTING.DIRECTION must contain a Float64[2, ...] array".to_string(),
        )),
    }
}

fn write_field_direction(
    ms_path: &Path,
    field_id: usize,
    ra_rad: f64,
    dec_rad: f64,
    new_ref: Option<DirectionRef>,
    clear_ephemeris: bool,
) -> Result<Option<String>, FixplanetsError> {
    let ms = MeasurementSet::open(ms_path)?;
    let field_path =
        MeasurementSet::linked_subtable_paths_strict(ms.main_table(), SubtableId::Field)?
            .into_iter()
            .next()
            .ok_or_else(|| MsError::MissingSubtable("FIELD".into()))?;
    drop(ms);
    write_field_direction_at_path(
        &field_path,
        field_id,
        ra_rad,
        dec_rad,
        new_ref,
        clear_ephemeris,
    )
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
    for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
        let ArrayValue::Float64(mut arr) = table.cell_accessor(field_id, col)?.array()?.clone()
        else {
            continue;
        };
        if arr.shape().len() >= 2 && arr.shape()[0] == 2 && arr.shape()[1] >= 1 {
            arr[[0, 0]] = ra_rad;
            arr[[1, 0]] = dec_rad;
            table
                .cell_accessor_mut(field_id, col)?
                .set(Value::Array(ArrayValue::Float64(arr)))?;
        }
    }

    if clear_ephemeris
        && table
            .schema()
            .is_some_and(|schema| schema.contains_column("EPHEMERIS_ID"))
        && table.is_cell_defined(field_id, "EPHEMERIS_ID")?
        && let ScalarValue::Int32(cur) = table.cell_accessor(field_id, "EPHEMERIS_ID")?.scalar()?
        && *cur >= 0
    {
        table
            .cell_accessor_mut(field_id, "EPHEMERIS_ID")?
            .set(Value::Scalar(ScalarValue::Int32(-1)))?;
        cols.push("EPHEMERIS_ID");
    }

    let mut warning = None;
    let mut ref_cols = Vec::new();
    if let Some(target_ref) = new_ref {
        for col in ["PHASE_DIR", "DELAY_DIR", "REFERENCE_DIR"] {
            if let Some(MeasRefDesc::VariableInt {
                ref_column,
                tab_ref_types,
                tab_ref_codes,
            }) = TableMeasDesc::reconstruct(&table, col).map(|d| d.ref_desc().clone())
            {
                if let Some(pos) = tab_ref_types
                    .iter()
                    .position(|name| name == target_ref.as_str())
                    && let Some(&code) = tab_ref_codes.get(pos)
                {
                    table
                        .cell_accessor_mut(field_id, &ref_column)?
                        .set(Value::Scalar(ScalarValue::Int32(code)))?;
                    ref_cols.push(ref_column);
                }
            } else if col == "PHASE_DIR" {
                warning = Some(
                    "PHASE_DIR is not a variable reference column. Will leave reference as is."
                        .to_string(),
                );
            }
        }
    }
    for rc in &ref_cols {
        cols.push(rc.as_str());
    }

    lock.record_write();
    table
        .prepare_patch()?
        .using_write_lock(Some(&lock))
        .save_selected_rows(&cols, &[field_id])?;
    lock.release()?;
    Ok(warning)
}

fn update_source_direction(
    ms_path: &Path,
    planet_name: &str,
    ra_rad: f64,
    dec_rad: f64,
) -> Result<(), FixplanetsError> {
    let ms = MeasurementSet::open(ms_path)?;
    let paths = MeasurementSet::linked_subtable_paths_strict(ms.main_table(), SubtableId::Source)?;
    drop(ms);
    let Some(source_path) = paths.into_iter().next() else {
        return Ok(());
    };
    update_source_direction_at_path(&source_path, planet_name, ra_rad, dec_rad)
}

fn update_source_direction_at_path(
    source_path: &Path,
    planet_name: &str,
    ra_rad: f64,
    dec_rad: f64,
) -> Result<(), FixplanetsError> {
    let mut lock = TableWriteLock::acquire_to_reread(source_path, 0)?;
    let mut table = lock.open_table(TableOptions::new(source_path))?;
    let mut changed = false;
    for row in 0..table.row_count() {
        let ScalarValue::String(name) = table.cell_accessor(row, "NAME")?.scalar()? else {
            continue;
        };
        if name == planet_name {
            let ArrayValue::Float64(mut arr) =
                table.cell_accessor(row, "DIRECTION")?.array()?.clone()
            else {
                continue;
            };
            if arr.len() >= 2 {
                if let Some(first) = arr.get_mut(0) {
                    *first = ra_rad;
                }
                if let Some(second) = arr.get_mut(1) {
                    *second = dec_rad;
                }
                table
                    .cell_accessor_mut(row, "DIRECTION")?
                    .set(Value::Array(ArrayValue::Float64(arr)))?;
                changed = true;
            }
        }
    }
    if changed {
        lock.record_write();
        // SOURCE may carry a Record column (SOURCE_MODEL), which partial row
        // saves refuse; save the whole small subtable under lock instead.
        table
            .prepare_write()
            .using_write_lock(Some(&lock))
            .save(measurement_set_table_options(source_path))?;
    }
    lock.release()?;
    Ok(())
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
    let prefix = format!("EPHEM{ephem_id}");
    if let Ok(entries) = std::fs::read_dir(&field_path) {
        for entry in entries.flatten() {
            let name = entry.file_name();
            if name.to_string_lossy().starts_with(&prefix) {
                return Ok(Some(entry.path().display().to_string()));
            }
        }
    }
    Ok(Some(prefix))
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
    use crate::subtables::SubTable;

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

        // B1950 is refused cleanly
        let err = apply_fixplanets(&FixplanetsRequest {
            vis: vis.clone(),
            field: "0".into(),
            direction: "B1950 0h0m0s 0d0m0s".into(),
            ..FixplanetsRequest::default()
        })
        .unwrap_err();
        assert!(err.to_string().contains("J2000 and solar system"));

        // Plain text file (MIME) is refused cleanly
        let mime = tmp.path().join("titan.eml");
        std::fs::write(&mime, "dummy").unwrap();
        let err_mime = apply_fixplanets(&FixplanetsRequest {
            vis: vis.clone(),
            field: "0".into(),
            direction: mime.to_string_lossy().into_owned(),
            ..FixplanetsRequest::default()
        })
        .unwrap_err();
        assert!(
            err_mime
                .to_string()
                .contains("Use of the JPL-Horizons MIME format file is deprecated")
        );

        // Set J2000 + fixuvw=True
        let orig_ms = MeasurementSet::open(&vis).unwrap();
        let orig_uvw = crate::selection::load_uvw_column(orig_ms.main_table(), &[0]).unwrap()[0];
        drop(orig_ms);

        let res = apply_fixplanets(&FixplanetsRequest {
            vis: vis.clone(),
            field: "0".into(),
            fixuvw: true,
            direction: "J2000 19h30m00 -40d00m00".into(),
            ..FixplanetsRequest::default()
        })
        .unwrap();
        assert_eq!(res.updated_fields, vec![0]);
        assert!(res.uvw_rows_updated > 0);

        let ms_after = MeasurementSet::open(&vis).unwrap();
        let dir = ms_after.metadata_field_direction(0, false, None).unwrap();
        assert_eq!(dir.direction.refer(), DirectionRef::J2000);
        let new_uvw = crate::selection::load_uvw_column(ms_after.main_table(), &[0]).unwrap()[0];
        assert!((new_uvw[0] - orig_uvw[0]).abs() > 1.0);

        // Set solar-system body SATURN + fixuvw=True
        drop(ms_after);
        let saturn = apply_fixplanets(&FixplanetsRequest {
            vis: vis.clone(),
            field: "0".into(),
            fixuvw: true,
            direction: "SATURN 0h0m0s 0d0m0s".into(),
            ..FixplanetsRequest::default()
        })
        .unwrap();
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
        let reopened = Table::open(TableOptions::new(&src_dir)).unwrap();
        let ArrayValue::Float64(arr) = reopened
            .cell_accessor(0, "DIRECTION")
            .unwrap()
            .array()
            .unwrap()
        else {
            panic!("expected Float64 array");
        };
        assert!((arr[0] - 1.25).abs() < 1e-12 && (arr[1] + 0.5).abs() < 1e-12);
    }
}
