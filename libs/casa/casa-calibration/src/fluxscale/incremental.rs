// SPDX-License-Identifier: LGPL-3.0-or-later
//! `setSpecify`/`specify` emits a constant G/T correction for every antenna.

use std::collections::{BTreeSet, HashMap};
use std::path::Path;

use casa_core::{ArrayValue, Complex32, RecordValue, ScalarValue, Value};
use casa_ms::observation_io::ObservationError;
use casa_tables::{Table, TableOptions};
use ndarray::ArrayD;

use super::{FluxScaleError, FluxScaleEstimate, GainSampleRow, selection::SampleMasks};
use crate::observation_identities::{CalIdentityError, validate_msv4_subtable_identities};

/// `createMemCalTable` starts again from the MS metadata, collapsing every
/// window to its mean frequency and signed aggregate widths, including unused
/// windows. Solved gain tables can contain different RESOLUTION/bandwidths.
pub(super) fn copy_metadata(source: &Path, stage: &Path) -> Result<(), FluxScaleError> {
    let failed =
        |error: casa_tables::TableError| crate::output_merge::invalid(stage, error.to_string());
    let main = Table::open_metadata_only(TableOptions::new(source)).map_err(failed)?;
    for name in ["ANTENNA", "FIELD", "OBSERVATION", "SPECTRAL_WINDOW"] {
        let path = super::resolve_subtable_path(&main, source, name);
        let table = Table::open(TableOptions::new(path)).map_err(failed)?;
        super::save_clean_subtable(&table, &stage.join(name))?;
    }
    collapse_spectral_windows(stage)
}

/// Copy incremental subtables from an observation-boundary [`casa_ms::MeasurementSet`]
/// (such as an MSv4's persisted subtables) and collapse its spectral windows.
pub(super) fn copy_metadata_from_ms(
    ms: &casa_ms::MeasurementSet,
    stage: &Path,
) -> Result<(), FluxScaleError> {
    for (id, name) in [
        (casa_ms::SubtableId::Antenna, "ANTENNA"),
        (casa_ms::SubtableId::Field, "FIELD"),
        (casa_ms::SubtableId::Observation, "OBSERVATION"),
        (casa_ms::SubtableId::SpectralWindow, "SPECTRAL_WINDOW"),
    ] {
        let table = ms.subtable(id).ok_or_else(|| {
            crate::output_merge::invalid(stage, format!("MeasurementSet has no {name} subtable"))
        })?;
        super::save_clean_subtable(table, &stage.join(name))?;
    }
    collapse_spectral_windows(stage)
}

fn incremental_identity_error(reason: impl Into<String>) -> FluxScaleError {
    FluxScaleError::Observation(Box::new(ObservationError::InvalidRequest {
        reason: reason.into(),
    }))
}

fn distinct_non_negative_ids(
    rows: &[GainSampleRow],
    pick: impl Fn(&GainSampleRow) -> i32,
    axis: &str,
) -> Result<BTreeSet<usize>, FluxScaleError> {
    let mut ids = BTreeSet::new();
    for row in rows {
        let raw = pick(row);
        let idx = usize::try_from(raw).map_err(|_| {
            incremental_identity_error(format!(
                "calibration table references negative {axis} ID {raw} under incremental=True on MSv4"
            ))
        })?;
        ids.insert(idx);
    }
    Ok(ids)
}

/// Verify that every field, antenna, and spectral window referenced in `rows`
/// matches the physical MSv4 entity at the same ordinal before replacing
/// incremental subtables with the MSv4 observation metadata.
pub(super) fn validate_msv4_identities(
    ms: &casa_ms::MeasurementSet,
    table: &Table,
    input_root: &Path,
    rows: &[GainSampleRow],
) -> Result<(), FluxScaleError> {
    let owner = crate::paths::subtable_owner(table, input_root)
        .map_err(|error| incremental_identity_error(error.to_string()))?;
    let fields = distinct_non_negative_ids(rows, |row| row.field_id, "field")?;
    let antennas = distinct_non_negative_ids(rows, |row| row.antenna_id, "antenna")?;
    let windows = distinct_non_negative_ids(rows, |row| row.spw_id, "spectral-window")?;
    validate_msv4_subtable_identities(ms, table, &owner, None, &fields, &antennas, &windows, true)
        .map_err(|error| match error {
            CalIdentityError::Observation(obs) => FluxScaleError::Observation(Box::new(obs)),
            CalIdentityError::Mismatch { axis, reason } => incremental_identity_error(format!(
                "incompatible MSv4 calibration {axis} identity: {reason} for incremental=True"
            )),
        })
}

fn collapse_spectral_windows(stage: &Path) -> Result<(), FluxScaleError> {
    let failed =
        |error: casa_tables::TableError| crate::output_merge::invalid(stage, error.to_string());
    let path = stage.join("SPECTRAL_WINDOW");
    let mut table = Table::open(TableOptions::new(&path)).map_err(failed)?;
    for row in 0..table.row_count() {
        let mut width = 0.;
        let mut num_chan = 1_i32;
        for column in ["CHAN_FREQ", "CHAN_WIDTH", "RESOLUTION", "EFFECTIVE_BW"] {
            let ArrayValue::Float64(values) = table
                .cell_accessor(row, column)
                .and_then(|cell| cell.array())
                .map_err(failed)?
            else {
                return Err(crate::output_merge::invalid(
                    &path,
                    format!("{column} is not Float64"),
                )
                .into());
            };
            if values.is_empty() {
                if column == "CHAN_FREQ" {
                    num_chan = 0;
                }
                continue;
            }
            let sum = values.iter().sum::<f64>();
            let value = if column == "CHAN_FREQ" {
                sum / values.len() as f64
            } else {
                sum
            };
            if column == "CHAN_WIDTH" {
                width = value;
            }
            table
                .cell_accessor_mut(row, column)
                .and_then(|mut cell| cell.set(Value::Array(ArrayValue::from_f64_vec(vec![value]))))
                .map_err(failed)?;
        }
        table
            .cell_accessor_mut(row, "NUM_CHAN")
            .and_then(|mut cell| cell.set(Value::Scalar(ScalarValue::Int32(num_chan))))
            .map_err(failed)?;
        table
            .cell_accessor_mut(row, "TOTAL_BANDWIDTH")
            .and_then(|mut cell| cell.set(Value::Scalar(ScalarValue::Float64(width.abs()))))
            .map_err(failed)?;
    }
    table.save(TableOptions::new(path)).map_err(failed)?;
    Ok(())
}

pub(super) fn populate(
    table: &mut Table,
    root: &Path,
    rows: &[GainSampleRow],
    estimates: &HashMap<(i32, i32), FluxScaleEstimate>,
    masks: &SampleMasks,
) -> Result<(), FluxScaleError> {
    let invalid =
        |error: casa_tables::TableError| crate::output_merge::invalid(root, error.to_string());
    let shape = rows
        .first()
        .ok_or_else(|| {
            crate::output_merge::invalid(root, "incremental fluxscale requires at least one row")
        })?
        .gains
        .raw_dim();
    let time = reference_time(rows, masks);
    let antennas = i32::try_from(
        Table::open(TableOptions::new(root.join("ANTENNA")))
            .map_err(invalid)?
            .row_count(),
    )
    .map_err(|_| crate::output_merge::invalid(root, "ANTENNA row count exceeds i32::MAX"))?;
    let windows = i32::try_from(
        Table::open(TableOptions::new(root.join("SPECTRAL_WINDOW")))
            .map_err(invalid)?
            .row_count(),
    )
    .map_err(|_| {
        crate::output_merge::invalid(root, "SPECTRAL_WINDOW row count exceeds i32::MAX")
    })?;
    let has_col = |name: &str| table.schema().is_some_and(|s| s.contains_column(name));
    let int_cols = [
        ("FIELD_ID", has_col("FIELD_ID")),
        ("SPECTRAL_WINDOW_ID", has_col("SPECTRAL_WINDOW_ID")),
        ("ANTENNA1", has_col("ANTENNA1")),
        ("ANTENNA2", has_col("ANTENNA2")),
        ("SCAN_NUMBER", has_col("SCAN_NUMBER")),
        ("OBSERVATION_ID", has_col("OBSERVATION_ID")),
        ("ARRAY_ID", has_col("ARRAY_ID")),
    ];
    let float_cols = [
        ("TIME", has_col("TIME"), time),
        ("INTERVAL", has_col("INTERVAL"), 0.),
        ("TIME_EXTRA_PREC", has_col("TIME_EXTRA_PREC"), 0.),
    ];
    let fields = rows.iter().map(|row| row.field_id).collect::<BTreeSet<_>>();
    for spw in 0..windows {
        for &field in &fields {
            let factor = estimates
                .get(&(field, spw))
                .map_or(1., |estimate| estimate.correction_factor);
            for antenna in 0..antennas {
                let mut row = RecordValue::new(Vec::new());
                let int_values = [field, spw, antenna, -1, -1, 0, 0];
                for ((column, present), value) in int_cols.iter().zip(int_values) {
                    if *present {
                        row.upsert(*column, Value::Scalar(ScalarValue::Int32(value)));
                    }
                }
                for (column, present, value) in float_cols {
                    if present {
                        row.upsert(column, Value::Scalar(ScalarValue::Float64(value)));
                    }
                }
                row.upsert(
                    "CPARAM",
                    Value::Array(ArrayValue::Complex32(ArrayD::from_elem(
                        shape.clone(),
                        Complex32::new(factor, 0.),
                    ))),
                );
                row.upsert(
                    "FLAG",
                    Value::Array(ArrayValue::Bool(ArrayD::from_elem(shape.clone(), false))),
                );
                for column in ["PARAMERR", "SNR"] {
                    row.upsert(
                        column,
                        Value::Array(ArrayValue::Float32(ArrayD::zeros(shape.clone()))),
                    );
                }
                table.add_row(row).map_err(invalid)?;
            }
        }
    }
    Ok(())
}

fn reference_time(rows: &[GainSampleRow], masks: &SampleMasks) -> f64 {
    let mut selected = rows
        .iter()
        .zip(&masks.logical)
        .filter_map(|(row, selected)| selected.then_some(row))
        .collect::<Vec<_>>();
    selected.sort_by(|a, b| {
        a.spw_id
            .cmp(&b.spw_id)
            .then(a.time_seconds.total_cmp(&b.time_seconds))
            .then(a.field_id.cmp(&b.field_id))
            .then(a.antenna_id.cmp(&b.antenna_id))
    });
    let (mut previous_field, mut time) = (i32::MIN, 0.);
    for row in selected {
        // Upstream assigns its whole mgreft vector on every increasing FIELD_ID.
        if row.field_id > previous_field {
            time = row.time_seconds;
        }
        previous_field = row.field_id;
    }
    time
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::PrimitiveType;
    use casa_tables::{ColumnSchema, TableSchema};

    fn make_spw_table(path: &Path, freqs: &[Vec<f64>]) {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("NUM_CHAN", PrimitiveType::Int32),
            ColumnSchema::scalar("TOTAL_BANDWIDTH", PrimitiveType::Float64),
            ColumnSchema::array_variable("CHAN_FREQ", PrimitiveType::Float64, None),
            ColumnSchema::array_variable("CHAN_WIDTH", PrimitiveType::Float64, None),
            ColumnSchema::array_variable("RESOLUTION", PrimitiveType::Float64, None),
            ColumnSchema::array_variable("EFFECTIVE_BW", PrimitiveType::Float64, None),
        ])
        .unwrap();
        let mut table = Table::with_schema_memory(schema);
        for chans in freqs {
            let widths = vec![1.0e6; chans.len()];
            let mut row = RecordValue::new(Vec::new());
            row.upsert(
                "NUM_CHAN",
                Value::Scalar(ScalarValue::Int32(chans.len() as i32)),
            );
            row.upsert(
                "TOTAL_BANDWIDTH",
                Value::Scalar(ScalarValue::Float64(widths.iter().sum())),
            );
            row.upsert(
                "CHAN_FREQ",
                Value::Array(ArrayValue::from_f64_vec(chans.clone())),
            );
            for col in ["CHAN_WIDTH", "RESOLUTION", "EFFECTIVE_BW"] {
                row.upsert(col, Value::Array(ArrayValue::from_f64_vec(widths.clone())));
            }
            table.add_row(row).unwrap();
        }
        table.save(TableOptions::new(path)).unwrap();
    }

    #[test]
    fn copy_metadata_removes_stale_files_and_collapses_empty_spw_safely() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.ms");
        let stage = dir.path().join("stage.cal");
        std::fs::create_dir_all(&stage).unwrap();

        let dummy_schema =
            TableSchema::new(vec![ColumnSchema::scalar("NAME", PrimitiveType::String)]).unwrap();
        let main = Table::with_schema_memory(dummy_schema.clone());
        main.save(TableOptions::new(&source)).unwrap();
        for name in ["ANTENNA", "FIELD", "OBSERVATION"] {
            let sub = Table::with_schema_memory(dummy_schema.clone());
            sub.save(TableOptions::new(source.join(name))).unwrap();
        }
        make_spw_table(
            &source.join("SPECTRAL_WINDOW"),
            &[vec![100.0e9, 102.0e9], vec![]],
        );

        // Pre-populate stage/SPECTRAL_WINDOW with a stale storage manager file.
        std::fs::create_dir_all(stage.join("SPECTRAL_WINDOW")).unwrap();
        std::fs::write(stage.join("SPECTRAL_WINDOW").join("table.f9"), b"stale").unwrap();

        copy_metadata(&source, &stage).unwrap();
        assert!(!stage.join("SPECTRAL_WINDOW").join("table.f9").exists());

        let spw = Table::open(TableOptions::new(stage.join("SPECTRAL_WINDOW"))).unwrap();
        assert_eq!(
            spw.cell_accessor(0, "NUM_CHAN").unwrap().value().unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(1)))
        );
        assert_eq!(
            spw.cell_accessor(1, "NUM_CHAN").unwrap().value().unwrap(),
            Some(&Value::Scalar(ScalarValue::Int32(0)))
        );
    }

    #[test]
    fn populate_rejects_empty_rows_without_panicking() {
        let dir = tempfile::tempdir().unwrap();
        let mut table = Table::with_schema_memory(
            TableSchema::new(vec![ColumnSchema::scalar("TIME", PrimitiveType::Float64)]).unwrap(),
        );
        let err = populate(
            &mut table,
            dir.path(),
            &[],
            &HashMap::new(),
            &SampleMasks::all(0),
        )
        .unwrap_err();
        assert!(matches!(err, FluxScaleError::CalibrationTable(_)));
    }
}
