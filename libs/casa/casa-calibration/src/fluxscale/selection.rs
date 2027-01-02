// SPDX-License-Identifier: LGPL-3.0-or-later
//! Calibration-row selections using the shared CASA selector grammars.

use std::collections::{BTreeMap, BTreeSet, HashSet};
use std::path::Path;

use casa_core::ArrayValue;
use casa_ms::selection::syntax::parse_numeric_row_id_ranges;
use casa_ms::selection::{
    AntennaRow, TimeDefaults, TimeSelection, TimeSelector, TimeSelectorDefaults,
    resolve_antenna_selector,
};
use casa_tables::{Table, TableOptions};

use super::{FluxScaleError, FluxScaleOptions, GainSampleRow};

pub(super) struct SampleMasks {
    /// Rows visited by CTIter before partial per-antenna suppression.
    pub(super) logical: Vec<bool>,
    pub(super) data: Vec<bool>,
    pub(super) threshold: Vec<bool>,
}

impl SampleMasks {
    pub(super) fn all(count: usize) -> Self {
        Self {
            logical: vec![true; count],
            data: vec![true; count],
            threshold: vec![true; count],
        }
    }
}

fn invalid(error: impl std::fmt::Display) -> FluxScaleError {
    FluxScaleError::UnsupportedInput {
        path: "fluxscale selection".into(),
        reason: error.to_string(),
    }
}

pub(super) fn sample_masks(
    input: &Table,
    root: &Path,
    rows: &[GainSampleRow],
    options: &FluxScaleOptions,
    fields: &BTreeSet<i32>,
) -> Result<SampleMasks, FluxScaleError> {
    if options.antenna.is_empty() && options.timerange.is_empty() && options.scan.is_empty() {
        let mut masks = SampleMasks::all(rows.len());
        for (index, row) in rows.iter().enumerate() {
            masks.data[index] = fields.contains(&row.field_id);
            masks.threshold[index] = masks.data[index];
            masks.logical[index] = masks.data[index];
        }
        return Ok(masks);
    }
    let partial_target = (!options.timerange.is_empty() || !options.scan.is_empty())
        .then(|| options.antenna.strip_prefix('!'))
        .flatten()
        .filter(|rest| !rest.trim().is_empty() && !rest.starts_with('!'));
    let partial = partial_target.is_some();
    let antenna = partial_target.unwrap_or(&options.antenna);
    let antenna_mask = antenna_mask(input, root, rows, antenna)?;
    let scan_ranges = if options.scan.is_empty() {
        None
    } else {
        Some(parse_numeric_row_id_ranges(&options.scan, "scan").map_err(invalid)?)
    };
    let logical = rows
        .iter()
        .zip(&antenna_mask)
        .map(|(row, antenna)| {
            *antenna
                && (partial || fields.contains(&row.field_id))
                && scan_ranges.as_ref().is_none_or(|ranges| {
                    ranges
                        .iter()
                        .any(|(a, b)| (*a..=*b).contains(&row.scan_number))
                })
        })
        .collect::<Vec<_>>();
    let selector = TimeSelector::parse(&options.timerange).map_err(invalid)?;
    let time = time_selection(rows, logical.iter().position(|value| *value), &selector)?;
    let selected = rows
        .iter()
        .zip(&logical)
        .map(|(row, logical)| *logical && time.holds(row.time_seconds))
        .collect::<Vec<_>>();
    if partial {
        // CASA's !antenna + time/scan mode restricts only ANTENNA1 IDs and
        // exact times actually present in the positive baseline selection.
        let mut antennas = HashSet::new();
        let mut times = HashSet::new();
        for (row, selected) in rows.iter().zip(&selected) {
            if *selected {
                antennas.insert(row.antenna_id);
                times.insert(super::stats::canonical_time_bits(row.time_seconds));
            }
        }
        let data = rows
            .iter()
            .map(|row| {
                fields.contains(&row.field_id)
                    && (times.is_empty()
                        || !antennas.contains(&row.antenna_id)
                        || times.contains(&super::stats::canonical_time_bits(row.time_seconds)))
            })
            .collect::<Vec<_>>();
        return Ok(SampleMasks {
            logical: rows
                .iter()
                .map(|row| fields.contains(&row.field_id))
                .collect(),
            threshold: data.clone(),
            data,
        });
    }
    // The upstream median pass ignores time/scan when antenna is empty.
    let threshold = if options.antenna.is_empty() {
        rows.iter()
            .map(|row| fields.contains(&row.field_id))
            .collect()
    } else {
        let mut first = BTreeMap::new();
        for (index, (row, logical)) in rows.iter().zip(&logical).enumerate() {
            if *logical {
                first.entry((row.field_id, row.spw_id)).or_insert(index);
            }
        }
        let times = first
            .into_iter()
            .map(|(key, index)| Ok((key, time_selection(rows, Some(index), &selector)?)))
            .collect::<Result<BTreeMap<_, _>, FluxScaleError>>()?;
        rows.iter()
            .zip(&logical)
            .map(|(row, logical)| {
                *logical
                    && times
                        .get(&(row.field_id, row.spw_id))
                        .is_some_and(|time| time.holds(row.time_seconds))
            })
            .collect()
    };
    Ok(SampleMasks {
        logical: selected.clone(),
        data: selected,
        threshold,
    })
}

fn time_selection(
    rows: &[GainSampleRow],
    first: Option<usize>,
    selector: &TimeSelector,
) -> Result<TimeSelection, FluxScaleError> {
    if selector.selects_all() {
        return Ok(TimeSelection::all());
    }
    let first_row = rows.first().ok_or_else(|| invalid("no calibration rows"))?;
    let logical_row = &rows[first.unwrap_or(0)];
    let defaults = |row: &GainSampleRow| TimeDefaults {
        time_mjd_s: row.time_seconds,
        exposure_s: row.interval_seconds,
    };
    selector
        .resolve(TimeSelectorDefaults {
            first_term: defaults(logical_row),
            later_terms: defaults(first_row),
        })
        .map_err(invalid)
}

fn antenna_mask(
    input: &Table,
    root: &Path,
    rows: &[GainSampleRow],
    expression: &str,
) -> Result<Vec<bool>, FluxScaleError> {
    if expression.is_empty() {
        return Ok(vec![true; rows.len()]);
    }
    let path = super::resolve_subtable_path(input, root, "ANTENNA");
    let table = Table::open(TableOptions::new(path)).map_err(invalid)?;
    let mut metadata = Vec::new();
    for index in 0..table.row_count() {
        let position = table
            .cell_accessor(index, "POSITION")
            .and_then(|cell| cell.array())
            .ok()
            .and_then(|array| match array {
                ArrayValue::Float64(values) if values.len() == 3 => Some([
                    values[ndarray::IxDyn(&[0])],
                    values[ndarray::IxDyn(&[1])],
                    values[ndarray::IxDyn(&[2])],
                ]),
                _ => None,
            })
            .unwrap_or([0.; 3]);
        metadata.push((
            super::get_string(&table, index, "NAME")?,
            super::get_string(&table, index, "STATION").unwrap_or_default(),
            position,
        ));
    }
    let metadata = metadata
        .iter()
        .map(|(name, station, position)| AntennaRow {
            name,
            station,
            position_m: *position,
        })
        .collect::<Vec<_>>();
    let selection = resolve_antenna_selector(&metadata, expression).map_err(invalid)?;
    Ok(rows
        .iter()
        .map(|row| selection.holds(row.antenna_id as usize, row.antenna2_id as usize))
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{Complex32, PrimitiveType, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, TableSchema};

    fn make_antenna_table(path: &Path, names: &[&str]) {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("NAME", PrimitiveType::String),
            ColumnSchema::scalar("STATION", PrimitiveType::String),
        ])
        .unwrap();
        let mut table = Table::with_schema_memory(schema);
        for name in names {
            let mut row = RecordValue::new(Vec::new());
            row.upsert("NAME", Value::Scalar(ScalarValue::String((*name).into())));
            row.upsert("STATION", Value::Scalar(ScalarValue::String("S0".into())));
            table.add_row(row).unwrap();
        }
        table.save(TableOptions::new(path)).unwrap();
    }

    fn make_row(antenna_id: i32, scan_number: i32, time_seconds: f64) -> GainSampleRow {
        GainSampleRow {
            row_index: 0,
            field_id: 0,
            spw_id: 0,
            antenna_id,
            antenna2_id: -1,
            time_seconds,
            interval_seconds: 10.0,
            scan_number,
            gains: super::super::GainCell::from_slice(&[Complex32::new(1.0, 0.0)], true),
            flags: super::super::GainCell::from_slice(&[false], true),
        }
    }

    #[test]
    fn partial_mode_rejects_bare_bang_and_double_bang() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("in.gcal");
        let main = Table::with_schema_memory(
            TableSchema::new(vec![ColumnSchema::scalar("TIME", PrimitiveType::Float64)]).unwrap(),
        );
        main.save(TableOptions::new(&root)).unwrap();
        make_antenna_table(&root.join("ANTENNA"), &["A0", "A1"]);
        let opened = Table::open(TableOptions::new(&root)).unwrap();
        let rows = vec![make_row(0, 1, 10.0), make_row(1, 2, 20.0)];
        let fields = BTreeSet::from([0]);

        for expr in ["!", "!!0"] {
            let opts = FluxScaleOptions {
                antenna: expr.into(),
                scan: "1".into(),
                ..Default::default()
            };
            let err = sample_masks(&opened, &root, &rows, &opts, &fields)
                .err()
                .expect("invalid antenna expression must fail");
            assert!(
                matches!(err, FluxScaleError::UnsupportedInput { .. }),
                "{expr}: {err:?}"
            );
        }
    }

    #[test]
    fn partial_mode_canonicalizes_signed_zero_and_resolves_linked_antenna() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path().join("in.gcal");
        let external_ant = dir.path().join("external_ANTENNA");
        make_antenna_table(&external_ant, &["EXT_A0", "EXT_A1"]);
        let mut main = Table::with_schema_memory(
            TableSchema::new(vec![ColumnSchema::scalar("TIME", PrimitiveType::Float64)]).unwrap(),
        );
        main.keywords_mut().upsert(
            "ANTENNA",
            Value::table_ref(external_ant.display().to_string()),
        );
        main.save(TableOptions::new(&root)).unwrap();
        let opened = Table::open(TableOptions::new(&root)).unwrap();

        let rows = vec![
            make_row(0, 1, 0.0),
            make_row(0, 2, -0.0),
            make_row(0, 2, 50.0),
            make_row(1, 2, 50.0),
        ];
        let opts = FluxScaleOptions {
            antenna: "!EXT_A0".into(),
            scan: "1".into(),
            ..Default::default()
        };
        let masks = sample_masks(&opened, &root, &rows, &opts, &BTreeSet::from([0])).unwrap();
        // EXT_A0 at -0.0 matches scan-1 timestamp 0.0; EXT_A0 at 50.0 is excluded; EXT_A1 kept.
        assert_eq!(masks.data, vec![true, true, false, true]);
    }
}
