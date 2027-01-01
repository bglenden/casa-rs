// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded MeasurementSet metadata and range probes.

use std::collections::BTreeSet;

use casa_core::{ArrayValue, ScalarValue};
use casa_tables::TableColumn;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::{
    MeasurementSet, MsError, MsReadPlan, MsResult, MsSelectionIoBudget, subtables::MsSpectralWindow,
};

const SPEED_OF_LIGHT_M_S: f64 = 299_792_458.0;

/// One named MeasurementSet subtable row exposed by the context probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MeasurementSetNamedContext {
    /// Zero-based subtable row.
    pub row: usize,
    /// Persisted name.
    pub name: String,
}

/// One spectral-window row exposed by the context probe.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MeasurementSetSpectralWindowContext {
    /// Zero-based SPECTRAL_WINDOW row.
    pub row: usize,
    /// Number of channels in the row.
    pub channel_count: usize,
    /// Mean channel frequency, or REF_FREQUENCY for a row without channels.
    pub center_frequency_hz: f64,
}

/// One observation row exposed by the context probe.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MeasurementSetObservationContext {
    /// Zero-based OBSERVATION row.
    pub row: usize,
    /// Persisted project identifier.
    pub project: String,
    /// Persisted telescope name.
    pub telescope_name: String,
}

/// One known MeasurementSet subtable and its schema role.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct MeasurementSetSubtableContext {
    /// Canonical subtable keyword/name.
    pub name: String,
    /// Whether the MeasurementSet schema requires this subtable.
    pub required: bool,
}

/// Bounded metadata context shared by frontend projections and selector edits.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MeasurementSetContext {
    /// MAIN-table row count.
    pub row_count: usize,
    /// FIELD rows.
    pub fields: Vec<MeasurementSetNamedContext>,
    /// SPECTRAL_WINDOW rows.
    pub spectral_windows: Vec<MeasurementSetSpectralWindowContext>,
    /// ANTENNA rows.
    pub antennas: Vec<MeasurementSetNamedContext>,
    /// OBSERVATION rows.
    pub observations: Vec<MeasurementSetObservationContext>,
    /// Unique STATE intent tokens in deterministic order.
    pub intents: Vec<String>,
    /// Unique non-negative FEED_ID values in deterministic order.
    pub feed_ids: Vec<i32>,
    /// Unique correlation/Stokes names in deterministic order.
    pub correlations: Vec<String>,
    /// MAIN-table column names in schema order.
    pub columns: Vec<String>,
    /// Present standard visibility-data columns in canonical order.
    pub data_columns: Vec<String>,
    /// Present standard subtables in canonical order.
    pub subtables: Vec<MeasurementSetSubtableContext>,
}

/// Finite UV-distance bounds observed in the MAIN table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MeasurementSetUvRange {
    /// Minimum projected UV distance in meters.
    pub min_meters: f64,
    /// Maximum projected UV distance in meters.
    pub max_meters: f64,
    /// Minimum projected UV distance in kilolambda.
    pub min_kilolambda: f64,
    /// Maximum projected UV distance in kilolambda.
    pub max_kilolambda: f64,
    /// Number of finite rows included in the probe.
    pub row_count: u64,
}

/// Finite MAIN-table time bounds in MJD seconds.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MeasurementSetTimeRange {
    /// Minimum time in MJD seconds.
    pub min_seconds: f64,
    /// Maximum time in MJD seconds.
    pub max_seconds: f64,
    /// Number of finite rows included in the probe.
    pub row_count: u64,
}

impl MeasurementSet {
    /// Read the bounded metadata context used by dataset probes and selector editors.
    ///
    /// # Errors
    ///
    /// Returns an error if any required metadata subtable or column cannot be
    /// read, or if a `SPECTRAL_WINDOW` row has a negative channel count.
    pub fn probe_context(&self) -> MsResult<MeasurementSetContext> {
        let fields = self.field()?;
        let fields = (0..fields.row_count())
            .map(|row| {
                Ok(MeasurementSetNamedContext {
                    row,
                    name: fields.name(row)?,
                })
            })
            .collect::<MsResult<Vec<_>>>()?;

        let spectral_windows = self.spectral_window()?;
        let spectral_windows = (0..spectral_windows.row_count())
            .map(|row| {
                Ok(MeasurementSetSpectralWindowContext {
                    row,
                    channel_count: usize::try_from(spectral_windows.num_chan(row)?).map_err(
                        |_| {
                            MsError::InvalidInput(format!(
                                "SPECTRAL_WINDOW row {row} has a negative channel count"
                            ))
                        },
                    )?,
                    center_frequency_hz: spectral_window_center_frequency_hz(
                        &spectral_windows,
                        row,
                    )?,
                })
            })
            .collect::<MsResult<Vec<_>>>()?;

        let antennas = self.antenna()?;
        let antennas = (0..antennas.row_count())
            .map(|row| {
                Ok(MeasurementSetNamedContext {
                    row,
                    name: antennas.name(row)?,
                })
            })
            .collect::<MsResult<Vec<_>>>()?;

        let observations = self.observation()?;
        let observations = (0..observations.row_count())
            .map(|row| {
                Ok(MeasurementSetObservationContext {
                    row,
                    project: observations.string(row, "PROJECT")?.trim().to_string(),
                    telescope_name: observations
                        .string(row, "TELESCOPE_NAME")?
                        .trim()
                        .to_string(),
                })
            })
            .collect::<MsResult<Vec<_>>>()?;

        let state = self.state()?;
        let mut intents = BTreeSet::new();
        for row in 0..state.row_count() {
            for intent in state
                .string(row, "OBS_MODE")?
                .split(',')
                .map(str::trim)
                .filter(|intent| !intent.is_empty())
            {
                intents.insert(intent.to_string());
            }
        }

        let feed = self.feed()?;
        let mut feed_ids = BTreeSet::new();
        for row in 0..feed.row_count() {
            let id = feed.i32(row, "FEED_ID")?;
            if id >= 0 {
                feed_ids.insert(id);
            }
        }

        let polarization = self.polarization()?;
        let mut correlations = BTreeSet::new();
        for row in 0..polarization.row_count() {
            correlations.extend(
                polarization
                    .corr_type(row)?
                    .into_iter()
                    .map(crate::listobs::stokes_name)
                    .map(str::to_string),
            );
        }

        let columns = self
            .main_table()
            .schema()
            .map(|schema| {
                schema
                    .columns()
                    .iter()
                    .map(|column| column.name().to_string())
                    .collect::<Vec<_>>()
            })
            .unwrap_or_default();
        let data_columns = crate::schema::main_table::VisibilityDataColumn::ALL
            .iter()
            .map(|column| column.name())
            .filter(|name| columns.iter().any(|column| column == *name))
            .map(str::to_string)
            .collect();
        let mut subtable_ids = self.subtable_ids();
        subtable_ids.sort();
        let subtables = subtable_ids
            .into_iter()
            .map(|id| MeasurementSetSubtableContext {
                name: id.name().to_string(),
                required: id.is_required(),
            })
            .collect();

        Ok(MeasurementSetContext {
            row_count: self.row_count(),
            fields,
            spectral_windows,
            antennas,
            observations,
            intents: intents.into_iter().collect(),
            feed_ids: feed_ids.into_iter().collect(),
            correlations: correlations.into_iter().collect(),
            columns,
            data_columns,
            subtables,
        })
    }

    /// Probe projected UV-distance bounds with a workload-derived bounded scan.
    ///
    /// # Errors
    ///
    /// Returns an error if MAIN has no rows, if `UVW`, `DATA_DESC_ID`,
    /// `DATA_DESCRIPTION`, or `SPECTRAL_WINDOW` cannot be read or have invalid
    /// types/shapes, or if no row has a finite projected UV distance.
    pub fn probe_uv_range(&self) -> MsResult<MeasurementSetUvRange> {
        let table = self.main_table();
        if table.row_count() == 0 {
            return Err(MsError::InvalidInput(
                "MeasurementSet has no MAIN rows".to_string(),
            ));
        }
        let data_description = self.data_description()?;
        let mut ddid_to_spw = Vec::with_capacity(data_description.row_count());
        for row in 0..data_description.row_count() {
            ddid_to_spw.push(data_description.spectral_window_id(row)?);
        }
        let spectral_windows = self.spectral_window()?;
        let mut spw_center_frequency_hz = Vec::with_capacity(spectral_windows.row_count());
        for row in 0..spectral_windows.row_count() {
            spw_center_frequency_hz
                .push(spectral_window_center_frequency_hz(&spectral_windows, row)?);
        }
        let plan = system_read_plan(table.row_count(), 3 * 8 + 4)?;
        let uvw_col = table.column_accessor("UVW")?;
        let ddid_col = table.column_accessor("DATA_DESC_ID")?;
        let mut min_meters = f64::INFINITY;
        let mut max_meters = f64::NEG_INFINITY;
        let mut min_kilolambda = f64::INFINITY;
        let mut max_kilolambda = f64::NEG_INFINITY;
        let mut seen_rows = 0u64;
        for start in (0..table.row_count()).step_by(plan.rows_per_block) {
            let end = start
                .saturating_add(plan.rows_per_block)
                .min(table.row_count());
            let rows = (start..end).collect::<Vec<_>>();
            let uvw_values = selected_uvw_values(&uvw_col, &rows)?;
            let ddids = selected_i32_values(&ddid_col, "DATA_DESC_ID", &rows)?;
            for (uvw, ddid) in uvw_values.into_iter().zip(ddids) {
                let uv_meters = uvw[0].hypot(uvw[1]);
                if !uv_meters.is_finite() {
                    continue;
                }
                min_meters = min_meters.min(uv_meters);
                max_meters = max_meters.max(uv_meters);
                if let Some(frequency_hz) = usize::try_from(ddid)
                    .ok()
                    .and_then(|idx| ddid_to_spw.get(idx).copied())
                    .and_then(|spw| usize::try_from(spw).ok())
                    .and_then(|spw| spw_center_frequency_hz.get(spw).copied())
                    .filter(|frequency| frequency.is_finite() && *frequency > 0.0)
                {
                    let kilolambda = (uv_meters / (SPEED_OF_LIGHT_M_S * 1_000.0)) * frequency_hz;
                    if kilolambda.is_finite() {
                        min_kilolambda = min_kilolambda.min(kilolambda);
                        max_kilolambda = max_kilolambda.max(kilolambda);
                    }
                }
                seen_rows += 1;
            }
        }
        if seen_rows == 0 || !min_meters.is_finite() || !max_meters.is_finite() {
            return Err(MsError::InvalidInput(
                "MeasurementSet UVW column did not contain finite UV distances".to_string(),
            ));
        }
        if !min_kilolambda.is_finite() || !max_kilolambda.is_finite() {
            min_kilolambda = 0.0;
            max_kilolambda = 0.0;
        }
        Ok(MeasurementSetUvRange {
            min_meters,
            max_meters,
            min_kilolambda,
            max_kilolambda,
            row_count: seen_rows,
        })
    }

    /// Probe finite MAIN-table time bounds with a workload-derived bounded scan.
    ///
    /// # Errors
    ///
    /// Returns an error if MAIN has no rows, if `TIME` cannot be read or has
    /// the wrong type, or if no row contains a finite timestamp.
    pub fn probe_time_range(&self) -> MsResult<MeasurementSetTimeRange> {
        let table = self.main_table();
        if table.row_count() == 0 {
            return Err(MsError::InvalidInput(
                "MeasurementSet has no MAIN rows".to_string(),
            ));
        }
        let plan = system_read_plan(table.row_count(), 8)?;
        let time_col = table.column_accessor("TIME")?;
        let mut min_seconds = f64::INFINITY;
        let mut max_seconds = f64::NEG_INFINITY;
        let mut seen_rows = 0u64;
        for start in (0..table.row_count()).step_by(plan.rows_per_block) {
            let end = start
                .saturating_add(plan.rows_per_block)
                .min(table.row_count());
            let rows = (start..end).collect::<Vec<_>>();
            for seconds in selected_f64_values(&time_col, "TIME", &rows)? {
                if seconds.is_finite() {
                    min_seconds = min_seconds.min(seconds);
                    max_seconds = max_seconds.max(seconds);
                    seen_rows += 1;
                }
            }
        }
        if seen_rows == 0 || !min_seconds.is_finite() || !max_seconds.is_finite() {
            return Err(MsError::InvalidInput(
                "MeasurementSet TIME column did not contain finite seconds".to_string(),
            ));
        }
        Ok(MeasurementSetTimeRange {
            min_seconds,
            max_seconds,
            row_count: seen_rows,
        })
    }
}

fn spectral_window_center_frequency_hz(
    spectral_windows: &MsSpectralWindow<'_>,
    row: usize,
) -> MsResult<f64> {
    let frequencies = spectral_windows.chan_freq(row)?;
    if frequencies.is_empty() {
        spectral_windows.ref_frequency(row)
    } else {
        Ok(frequencies.iter().sum::<f64>() / frequencies.len() as f64)
    }
}

fn system_read_plan(row_count: usize, requested_bytes_per_row: usize) -> MsResult<MsReadPlan> {
    let budget = MsSelectionIoBudget::from_system_memory(1, requested_bytes_per_row, None)
        .map_err(|error| MsError::InvalidInput(error.to_string()))?;
    MsReadPlan::new(row_count, budget).map_err(|error| MsError::InvalidInput(error.to_string()))
}

fn selected_i32_values(
    accessor: &TableColumn<'_>,
    column: &'static str,
    rows: &[usize],
) -> MsResult<Vec<i32>> {
    accessor
        .scalar_cells_owned_for_rows(rows)?
        .into_iter()
        .zip(rows.iter().copied())
        .map(|(value, row)| match value {
            Some(ScalarValue::Int32(value)) => Ok(value),
            Some(other) => Err(MsError::ColumnTypeMismatch {
                column: column.to_string(),
                table: "MAIN".to_string(),
                expected: "Int32".to_string(),
                found: format!("{:?}", other.primitive_type()),
            }),
            None => Err(MsError::MissingColumn {
                column: format!("{column}[row={row}]"),
                table: "MAIN".to_string(),
            }),
        })
        .collect()
}

fn selected_f64_values(
    accessor: &TableColumn<'_>,
    column: &'static str,
    rows: &[usize],
) -> MsResult<Vec<f64>> {
    accessor
        .scalar_cells_owned_for_rows(rows)?
        .into_iter()
        .zip(rows.iter().copied())
        .map(|(value, row)| match value {
            Some(ScalarValue::Float64(value)) => Ok(value),
            Some(other) => Err(MsError::ColumnTypeMismatch {
                column: column.to_string(),
                table: "MAIN".to_string(),
                expected: "Float64".to_string(),
                found: format!("{:?}", other.primitive_type()),
            }),
            None => Err(MsError::MissingColumn {
                column: format!("{column}[row={row}]"),
                table: "MAIN".to_string(),
            }),
        })
        .collect()
}

fn selected_uvw_values(accessor: &TableColumn<'_>, rows: &[usize]) -> MsResult<Vec<[f64; 3]>> {
    accessor
        .array_cells_owned_uncached(rows)?
        .into_iter()
        .zip(rows.iter().copied())
        .map(|(value, row)| match value {
            Some(ArrayValue::Float64(values)) => {
                if values.len() != 3 {
                    return Err(MsError::InvalidInput(format!(
                        "UVW row {row} must have three values, found {}",
                        values.len()
                    )));
                }
                let mut iter = values.iter().copied();
                Ok([
                    iter.next().expect("3 UVW values"),
                    iter.next().expect("3 UVW values"),
                    iter.next().expect("3 UVW values"),
                ])
            }
            Some(other) => Err(MsError::ColumnTypeMismatch {
                column: "UVW".to_string(),
                table: "MAIN".to_string(),
                expected: "Float64[3]".to_string(),
                found: format!("{:?}", other.primitive_type()),
            }),
            None => Err(MsError::MissingColumn {
                column: format!("UVW[row={row}]"),
                table: "MAIN".to_string(),
            }),
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::SPEED_OF_LIGHT_M_S;
    use crate::{MeasurementSet, MeasurementSetBuilder, MsError};
    use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};

    fn make_record(columns: &[crate::column_def::ColumnDef]) -> RecordValue {
        RecordValue::new(
            columns
                .iter()
                .map(|c| RecordField::new(c.name, crate::test_helpers::default_value_for_def(c)))
                .collect(),
        )
    }

    fn add_spw_and_dd(ms: &mut MeasurementSet, freq_hz: f64, spw_id: i32) {
        let mut spw = make_record(crate::schema::spectral_window::REQUIRED_COLUMNS);
        spw.upsert("NUM_CHAN", Value::Scalar(ScalarValue::Int32(1)));
        spw.upsert(
            "REF_FREQUENCY",
            Value::Scalar(ScalarValue::Float64(freq_hz)),
        );
        spw.upsert(
            "CHAN_FREQ",
            Value::Array(ArrayValue::Float64(ndarray::arr1(&[freq_hz]).into_dyn())),
        );
        ms.spectral_window_mut()
            .unwrap()
            .table_mut()
            .add_row(spw)
            .unwrap();

        let mut dd = make_record(crate::schema::data_description::REQUIRED_COLUMNS);
        dd.upsert(
            "SPECTRAL_WINDOW_ID",
            Value::Scalar(ScalarValue::Int32(spw_id)),
        );
        ms.data_description_mut()
            .unwrap()
            .table_mut()
            .add_row(dd)
            .unwrap();
    }

    fn add_main_row(ms: &mut MeasurementSet, time: f64, uvw: [f64; 3], ddid: i32) {
        let mut row = make_record(crate::schema::main_table::REQUIRED_COLUMNS);
        row.upsert("TIME", Value::Scalar(ScalarValue::Float64(time)));
        row.upsert("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(ddid)));
        row.upsert(
            "UVW",
            Value::Array(ArrayValue::Float64(ndarray::arr1(&uvw).into_dyn())),
        );
        ms.main_table_mut().add_row(row).unwrap();
    }

    #[test]
    fn probe_uv_range_ignores_infinite_spw_frequency_and_negative_ddid() {
        let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        add_spw_and_dd(&mut ms, 1.5e9, 0);
        add_spw_and_dd(&mut ms, f64::INFINITY, 1);

        // Row 0 has valid SPW 0; Row 1 has infinite SPW 1; Row 2 has negative DDID.
        add_main_row(&mut ms, 100.0, [300.0, 400.0, 0.0], 0);
        add_main_row(&mut ms, 200.0, [600.0, 800.0, 0.0], 1);
        add_main_row(&mut ms, 300.0, [0.0, 0.0, 0.0], -1);

        let range = ms.probe_uv_range().unwrap();
        assert_eq!(range.row_count, 3);
        assert_eq!(range.min_meters, 0.0);
        assert_eq!(range.max_meters, 1000.0);
        let expected_kl = (500.0 / (SPEED_OF_LIGHT_M_S * 1_000.0)) * 1.5e9;
        assert!((range.min_kilolambda - expected_kl).abs() < 1e-9);
        assert!((range.max_kilolambda - expected_kl).abs() < 1e-9);
    }

    #[test]
    fn probe_uv_and_time_reject_empty_and_non_finite_tables() {
        let empty = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        assert!(matches!(
            empty.probe_uv_range(),
            Err(MsError::InvalidInput(_))
        ));
        assert!(matches!(
            empty.probe_time_range(),
            Err(MsError::InvalidInput(_))
        ));

        let mut non_finite = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
        add_spw_and_dd(&mut non_finite, 1.0e9, 0);
        add_main_row(&mut non_finite, f64::NAN, [f64::NAN, 1.0, 0.0], 0);
        assert!(matches!(
            non_finite.probe_uv_range(),
            Err(MsError::InvalidInput(_))
        ));
        assert!(matches!(
            non_finite.probe_time_range(),
            Err(MsError::InvalidInput(_))
        ));
    }
}
