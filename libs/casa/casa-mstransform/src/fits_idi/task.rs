// SPDX-License-Identifier: LGPL-3.0-or-later
//! High-level `importfitsidi` task over [`stage_fits_idi`](super::stage_fits_idi)
//! and [`concatenate`](crate::tool_concatenate::concatenate).

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

use casa_core::{ArrayValue, ScalarValue, Value};
use casa_ms::fits_visibility::reader_support::invalid;
use casa_ms::{
    MeasurementSet, MsResult, SubtableId, measurement_set_table_options,
    open_staged_subtable_for_write,
};
use casa_tables::{Table, TableOptions, TableWriteLock};

use super::{FitsIdiOptions, stage_fits_idi};
use crate::tool_concatenate::{PhysicalConcatenation, TestConcatenation, concatenate};
use crate::transform::{TransformTaskHistory, append_task_history};

const SPEC_FRAMES: [(&str, i32); 6] = [
    ("REST", 0),
    ("LSRK", 1),
    ("LSRD", 2),
    ("BARY", 3),
    ("GEO", 4),
    ("TOPO", 5),
];

const COORD_FRAMES: [&str; 3] = ["ICRS", "B1950", "J2000"];

/// Options matching CASA 6.7.6.14 `importfitsidi`.
#[derive(Debug, Clone)]
pub struct ImportFitsIdiOptions {
    /// One or more input FITS-IDI files concatenated in order.
    pub fits_idi_files: Vec<PathBuf>,
    /// Output MeasurementSet path.
    pub output_ms: PathBuf,
    /// Give constant `OBSERVATION_ID == 0` when all inputs share the same telescope.
    pub const_obs_id: bool,
    /// Minimum time gap (seconds) between integrations to start a new scan.
    pub scan_reindex_gap_s: f64,
    /// Spectral reference frame (`REST`, `LSRK`, `LSRD`, `BARY`, `GEO`, `TOPO`).
    pub spec_frame: String,
    /// Coordinate reference frame (`""`, `ICRS`, `B1950`, `J2000`).
    pub coord_frame: String,
    /// Optional task HISTORY provenance entry.
    pub history: Option<TransformTaskHistory>,
}

impl Default for ImportFitsIdiOptions {
    fn default() -> Self {
        Self {
            fits_idi_files: Vec::new(),
            output_ms: PathBuf::new(),
            const_obs_id: false,
            scan_reindex_gap_s: 0.0,
            spec_frame: "GEO".to_owned(),
            coord_frame: String::new(),
            history: None,
        }
    }
}

/// Summary returned by [`import_fits_idi`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ImportFitsIdiReport {
    /// Output MeasurementSet path.
    pub output_ms: PathBuf,
    /// Correlator diagnostics emitted during FITS-IDI ingestion.
    pub diagnostics: Vec<String>,
}

/// Convert one or more FITS-IDI files into an MSv2 MeasurementSet matching CASA's
/// `importfitsidi` task semantics.
///
/// # Errors
/// Returns an error if no input files are given, `spec_frame`/`coord_frame` are
/// invalid, FITS-IDI parsing fails, concatenation fails, or output publication fails.
pub fn import_fits_idi(options: &ImportFitsIdiOptions) -> MsResult<ImportFitsIdiReport> {
    if options.fits_idi_files.is_empty() {
        return Err(invalid("importfitsidi requires at least one input file"));
    }
    let spec_upper = if options.spec_frame.is_empty() {
        "GEO".to_owned()
    } else {
        options.spec_frame.to_ascii_uppercase()
    };
    let Some(&(_, spec_code)) = SPEC_FRAMES.iter().find(|&&(name, _)| name == spec_upper) else {
        return Err(invalid(format!(
            "Value {spec_upper} of parameter specframe invalid. Possible values are REST, LSRK, LSRD, BARY, GEO, TOPO"
        )));
    };
    let coord_upper = options.coord_frame.to_ascii_uppercase();
    if !coord_upper.is_empty() && !COORD_FRAMES.contains(&coord_upper.as_str()) {
        return Err(invalid(format!(
            "Value {coord_upper} of parameter coordframe invalid. Possible values are ICRS, B1950, J2000"
        )));
    }

    let first = &options.fits_idi_files[0];
    let staged = stage_fits_idi(first, &options.output_ms, FitsIdiOptions::default())?;
    let mut diagnostics = staged.publish()?;

    if options.fits_idi_files.len() > 1 {
        let parent = options
            .output_ms
            .parent()
            .filter(|p| !p.as_os_str().is_empty())
            .unwrap_or_else(|| Path::new("."));
        let mas = std::f64::consts::PI / 648_000_000.0;
        let mut locks: BTreeMap<PathBuf, TableWriteLock> = BTreeMap::new();
        for extra in &options.fits_idi_files[1..] {
            let tmp_dir = tempfile::Builder::new()
                .prefix(".fits-idi-part-")
                .tempdir_in(parent)
                .map_err(invalid)?;
            let part_ms = tmp_dir.path().join("part.ms");
            let staged_part = stage_fits_idi(extra, &part_ms, FitsIdiOptions::default())?;
            diagnostics.extend(staged_part.publish()?);
            let request = PhysicalConcatenation {
                metadata: TestConcatenation {
                    frequency_hz: 1.0,
                    direction_rad: mas,
                    respect_name: false,
                    frequency_text: "0 ",
                    direction_text: "0 ",
                    donor_name: &part_ms.display().to_string(),
                    attached_name: &options.output_ms,
                },
                weight_scale: 1.0,
                handling: 0,
                output: None,
            };
            concatenate(&options.output_ms, &part_ms, &request, &mut locks)?;
        }
    }

    if options.const_obs_id {
        collapse_observation_ids(&options.output_ms)?;
    }
    if options.scan_reindex_gap_s > 0.0 {
        reindex_scans(&options.output_ms, options.scan_reindex_gap_s)?;
    }
    set_spectral_frame(&options.output_ms, spec_code)?;
    if spec_upper == "TOPO" {
        tracing::warn!("NOTE: reference position for TOPO frame will be the observatory location");
    }
    set_coord_frame(&options.output_ms, &coord_upper)?;

    for diagnostic in &diagnostics {
        tracing::warn!("{diagnostic}");
    }

    if let Some(history) = &options.history {
        append_task_history(&options.output_ms, history)
            .map_err(|error| invalid(error.to_string()))?;
    }

    Ok(ImportFitsIdiReport {
        output_ms: options.output_ms.clone(),
        diagnostics,
    })
}

fn collapse_observation_ids(ms_path: &Path) -> MsResult<()> {
    let obs_path = ms_path.join(SubtableId::Observation.name());
    let mut obs = open_staged_subtable_for_write(&obs_path)?;
    let nobs = obs.row_count();
    let mut same_telescope = true;
    if nobs > 1 {
        let telescopes = obs
            .column_accessor("TELESCOPE_NAME")?
            .scalar_cells_owned()?;
        let first = telescopes.first().and_then(|v| v.as_ref());
        same_telescope = telescopes.iter().skip(1).all(|v| v.as_ref() == first);
        if same_telescope {
            let obs_rows: Vec<usize> = (0..nobs).collect();
            let ranges = obs
                .column_accessor("TIME_RANGE")?
                .array_cells_owned(&obs_rows)?;
            let mut min_t = f64::INFINITY;
            let mut max_t = f64::NEG_INFINITY;
            for cell in ranges.into_iter().flatten() {
                if let ArrayValue::Float64(arr) = cell
                    && let Some(slice) = arr.as_slice()
                    && slice.len() >= 2
                {
                    min_t = min_t.min(slice[0]);
                    max_t = max_t.max(slice[1]);
                }
            }
            if min_t.is_finite() && max_t.is_finite() {
                let updated = ArrayValue::Float64(
                    ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&[2]), vec![min_t, max_t])
                        .map_err(invalid)?,
                );
                obs.cell_accessor_mut(0, "TIME_RANGE")?
                    .set(Value::Array(updated))?;
            }
            let remove_rows: Vec<usize> = (1..nobs).collect();
            obs.remove_rows(&remove_rows)?;
            obs.save(measurement_set_table_options(&obs_path))?;
        } else {
            tracing::warn!(
                "The input files stem from different telescopes. Need to give different obs id."
            );
        }
    }
    drop(obs);

    if same_telescope {
        let mut main = open_staged_subtable_for_write(ms_path)?;
        let rows = main.row_count();
        if rows > 0 {
            {
                let mut writer = main.row_accessor_mut().prepare(&["OBSERVATION_ID"])?;
                let slot = writer
                    .column_index("OBSERVATION_ID")
                    .expect("prepared OBSERVATION_ID");
                for row in 0..rows {
                    writer.seek(row)?;
                    writer.set_value_at(slot, Value::Scalar(ScalarValue::Int32(0)))?;
                }
                writer.flush()?;
            }
            main.prepare_patch()?
                .save_selected_columns(&["OBSERVATION_ID"])?;
        }
    }
    Ok(())
}

fn reindex_scans(ms_path: &Path, gap_seconds: f64) -> MsResult<()> {
    let mut main = open_staged_subtable_for_write(ms_path)?;
    let rows = main.row_count();
    if rows == 0 {
        return Ok(());
    }
    let times = read_f64_col(&main, "TIME")?;
    let fields = read_i32_col(&main, "FIELD_ID")?;
    let array_ids = read_i32_col(&main, "ARRAY_ID")?;
    let mut scan_numbers = read_i32_col(&main, "SCAN_NUMBER")?;

    let mut order: Vec<usize> = (0..rows).collect();
    order.sort_by(|&a, &b| times[a].total_cmp(&times[b]));

    let mut scan_number = 0_i32;
    let mut scan_by_field = BTreeMap::<i32, i32>::new();
    let mut prev_time = BTreeMap::<i32, f64>::new();
    let mut prev_array_id = array_ids[order[0]];

    for &idx in &order {
        let time_now = times[idx];
        let field_now = fields[idx];
        let array_now = array_ids[idx];
        let last_time = prev_time.get(&field_now).copied().unwrap_or(0.0);
        if (time_now - last_time > gap_seconds) || (array_now != prev_array_id) {
            scan_number += 1;
            scan_by_field.insert(field_now, scan_number);
        }
        scan_numbers[idx] = *scan_by_field.get(&field_now).unwrap_or(&scan_number);
        prev_time.insert(field_now, time_now);
        prev_array_id = array_now;
    }

    {
        let mut writer = main.row_accessor_mut().prepare(&["SCAN_NUMBER"])?;
        let slot = writer
            .column_index("SCAN_NUMBER")
            .expect("prepared SCAN_NUMBER");
        for (row, scan) in scan_numbers.into_iter().enumerate() {
            writer.seek(row)?;
            writer.set_value_at(slot, Value::Scalar(ScalarValue::Int32(scan)))?;
        }
        writer.flush()?;
    }
    main.prepare_patch()?
        .save_selected_columns(&["SCAN_NUMBER"])?;
    Ok(())
}

fn set_spectral_frame(ms_path: &Path, meas_freq_ref: i32) -> MsResult<()> {
    let spw_path = ms_path.join(SubtableId::SpectralWindow.name());
    let mut spw = open_staged_subtable_for_write(&spw_path)?;
    let rows = spw.row_count();
    if rows > 0 {
        {
            let mut writer = spw.row_accessor_mut().prepare(&["MEAS_FREQ_REF"])?;
            let slot = writer
                .column_index("MEAS_FREQ_REF")
                .expect("prepared MEAS_FREQ_REF");
            for row in 0..rows {
                writer.seek(row)?;
                writer.set_value_at(slot, Value::Scalar(ScalarValue::Int32(meas_freq_ref)))?;
            }
            writer.flush()?;
        }
        spw.prepare_patch()?
            .save_selected_columns(&["MEAS_FREQ_REF"])?;
    }
    Ok(())
}

fn set_coord_frame(ms_path: &Path, coord_frame: &str) -> MsResult<()> {
    let field_path = ms_path.join(SubtableId::Field.name());
    let mut field = open_staged_subtable_for_write(&field_path)?;
    let mut changed = false;
    for col in ["DELAY_DIR", "PHASE_DIR", "REFERENCE_DIR"] {
        if let Some(mut kwds) = field.column_keywords(col).cloned()
            && let Some(Value::Record(mut measinfo)) = kwds.get("MEASINFO").cloned()
        {
            let current = match measinfo.get("Ref") {
                Some(Value::Scalar(ScalarValue::String(s))) => s.clone(),
                _ => String::new(),
            };
            let target = if !coord_frame.is_empty() {
                Some(coord_frame.to_owned())
            } else if current == "J2000" {
                Some("ICRS".to_owned())
            } else {
                None
            };
            if let Some(new_ref) = target
                && new_ref != current
            {
                measinfo.upsert("Ref", Value::Scalar(ScalarValue::String(new_ref)));
                kwds.upsert("MEASINFO", Value::Record(measinfo));
                field.set_column_keywords(col, kwds);
                changed = true;
            }
        }
    }
    if changed {
        field.save_metadata_only(TableOptions::new(&field_path))?;
    }
    let _ = MeasurementSet::open(ms_path)?;
    Ok(())
}

fn read_f64_col(table: &Table, name: &str) -> MsResult<Vec<f64>> {
    table
        .column_accessor(name)?
        .scalar_cells_owned()?
        .into_iter()
        .enumerate()
        .map(|(row, value)| match value {
            Some(ScalarValue::Float64(v)) => Ok(v),
            Some(ScalarValue::Float32(v)) => Ok(f64::from(v)),
            _ => Err(invalid(format!("expected {name} float at row {row}"))),
        })
        .collect()
}

fn read_i32_col(table: &Table, name: &str) -> MsResult<Vec<i32>> {
    table
        .column_accessor(name)?
        .scalar_cells_owned()?
        .into_iter()
        .enumerate()
        .map(|(row, value)| match value {
            Some(ScalarValue::Int32(v)) => Ok(v),
            _ => Err(invalid(format!("expected {name} Int32 at row {row}"))),
        })
        .collect()
}
