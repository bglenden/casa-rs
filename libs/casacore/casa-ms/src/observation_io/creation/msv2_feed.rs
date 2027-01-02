// SPDX-License-Identifier: LGPL-3.0-or-later
//! Preserve the validity of retained static MSv2 feeds. The catalogue
//! matches receptors; their original validity must not become the MAIN span.
use super::{combine::Combined, inputs::Input, msv2_tables::Layout};
use crate::observation_io::update::{request_error, storage};
use crate::{MeasurementSet, SubtableId};
use casa_core::{RecordValue, ScalarValue, Value};
use casa_observation::ObservationError;

fn integer(row: &RecordValue, name: &str) -> Result<i32, ObservationError> {
    match row.get(name) {
        Some(Value::Scalar(ScalarValue::Int32(value))) => Ok(*value),
        _ => Err(request_error(format!("FEED {name} is not int32"))),
    }
}

fn real(row: &RecordValue, name: &str) -> Result<f64, ObservationError> {
    match row.get(name) {
        Some(Value::Scalar(ScalarValue::Float64(value))) if value.is_finite() => Ok(*value),
        Some(Value::Scalar(ScalarValue::Float64(_))) => {
            Err(request_error(format!("FEED {name} is not finite")))
        }
        _ => Err(request_error(format!("FEED {name} is not float64"))),
    }
}

/// MSFeedColumns::matchFeed extends a matching row when its old validity
/// does not cover the incoming one. An old zero interval means unlimited.
fn merge_validity(
    output: &mut casa_tables::Table,
    target: usize,
    (old_time, old_interval): (f64, f64),
    (new_time, new_interval): (f64, f64),
) -> Result<(), ObservationError> {
    let old_half = if old_interval == 0.0 {
        5.0e17
    } else {
        old_interval / 2.0
    };
    let new_half = new_interval / 2.0;
    let offset = new_time - old_time;
    if !offset.is_finite() {
        return Err(request_error("FEED validity time offset overflows"));
    }
    let low = offset - new_half;
    let high = offset + new_half;
    if low.is_finite() && high.is_finite() && -old_half <= low && old_half >= high {
        return Ok(());
    }
    let centre = old_time + offset / 2.0;
    let interval = 2.0 * (old_half.max(high) - offset / 2.0);
    if !(centre.is_finite() && interval.is_finite()) {
        return Err(request_error("FEED merged validity overflows"));
    }
    for (column, value) in [("TIME", centre), ("INTERVAL", interval)] {
        output
            .row_accessor_mut()
            .set_cell(target, column, Value::Scalar(ScalarValue::Float64(value)))
            .map_err(storage)?;
    }
    Ok(())
}

fn project_to_schema(row: &RecordValue, output: &casa_tables::Table) -> RecordValue {
    let Some(schema) = output.schema() else {
        return row.clone();
    };
    RecordValue::new(
        row.fields()
            .iter()
            .filter(|field| schema.contains_column(&field.name))
            .cloned()
            .collect(),
    )
}

pub(super) fn preserve(
    ms: &mut MeasurementSet,
    inputs: &[Input],
    combined: &Combined,
    layout: &Layout,
) -> Result<(), ObservationError> {
    let Some(output) = ms.subtable_mut(SubtableId::Feed) else {
        return Ok(());
    };
    if inputs.len() != combined.rows.len() {
        return Err(request_error(
            "FEED input count does not match combined row maps",
        ));
    }
    let mut written = vec![false; output.row_count()];
    for (input, map) in inputs.iter().zip(&combined.rows) {
        let Some(source) = input
            .msv2()
            .and_then(|input| input.measurement_set().subtable(SubtableId::Feed))
        else {
            continue;
        };
        let catalogue = input.observation().catalogue();
        if catalogue.partitions.len() != map.partitions.len() {
            return Err(request_error(
                "FEED partition count does not match row placements",
            ));
        }
        for row in source.rows().map_err(storage)? {
            let antenna = integer(row, "ANTENNA_ID")?;
            let antenna = usize::try_from(antenna)
                .ok()
                .and_then(|id| map.antennas.get(id).copied())
                .filter(|&mapped| mapped >= 0)
                .ok_or_else(|| request_error("FEED names an unknown antenna"))?;
            let feed = integer(row, "FEED_ID")?;
            let window = integer(row, "SPECTRAL_WINDOW_ID")?;
            let incoming_validity = (real(row, "TIME")?, real(row, "INTERVAL")?);
            let mut windows = Vec::new();
            for (partition, placement) in catalogue.partitions.iter().zip(&map.partitions) {
                if window < 0 || u32::try_from(window).ok() == Some(partition.window.0) {
                    let mapped = layout
                        .spectral_window
                        .get(placement.output)
                        .copied()
                        .filter(|id| *id >= 0)
                        .ok_or_else(|| request_error("FEED names an invalid spectral window"))?;
                    windows.push(mapped);
                }
            }
            let mut matched = false;
            for (target, assigned) in written.iter_mut().enumerate() {
                let (target_antenna, target_feed, target_window, old_validity) = {
                    let target_row = output.row_accessor().row(target).map_err(storage)?;
                    let target_antenna = integer(target_row, "ANTENNA_ID")?;
                    let target_feed = integer(target_row, "FEED_ID")?;
                    let target_window = integer(target_row, "SPECTRAL_WINDOW_ID")?;
                    let old_validity = if *assigned {
                        Some((real(target_row, "TIME")?, real(target_row, "INTERVAL")?))
                    } else {
                        None
                    };
                    (target_antenna, target_feed, target_window, old_validity)
                };
                if target_antenna != antenna
                    || target_feed != feed
                    || (target_window >= 0 && !windows.contains(&target_window))
                {
                    continue;
                }
                matched = true;
                if let Some(old_validity) = old_validity {
                    merge_validity(output, target, old_validity, incoming_validity)?;
                    continue;
                }
                for (column, value) in [
                    ("TIME", incoming_validity.0),
                    ("INTERVAL", incoming_validity.1),
                ] {
                    output
                        .row_accessor_mut()
                        .set_cell(target, column, Value::Scalar(ScalarValue::Float64(value)))
                        .map_err(storage)?;
                }
                if window < 0 {
                    output
                        .row_accessor_mut()
                        .set_cell(
                            target,
                            "SPECTRAL_WINDOW_ID",
                            Value::Scalar(ScalarValue::Int32(-1)),
                        )
                        .map_err(storage)?;
                }
                *assigned = true;
            }
            if !matched {
                // An unused antenna still owns its FEED rows. CASA keeps
                // them even though the scientific batches never name it.
                let mapped_window = if window < 0 {
                    -1
                } else {
                    let first = *windows.first().ok_or_else(|| {
                        request_error("FEED of an unused spectral window is outside #939")
                    })?;
                    if windows.iter().any(|&other| other != first) {
                        return Err(request_error("ambiguous FEED spectral window mapping"));
                    }
                    first
                };
                let mut row = project_to_schema(row, output);
                *row.get_mut("ANTENNA_ID").expect("checked antenna") =
                    Value::Scalar(ScalarValue::Int32(antenna));
                *row.get_mut("SPECTRAL_WINDOW_ID").expect("checked window") =
                    Value::Scalar(ScalarValue::Int32(mapped_window));
                output.add_row(row).map_err(storage)?;
                written.push(true);
            }
        }
    }
    let mut duplicates = Vec::new();
    let rows = output.rows().map_err(storage)?;
    for row in 0..rows.len() {
        if rows[..row].contains(&rows[row]) {
            duplicates.push(row);
        }
    }
    if !duplicates.is_empty() {
        output.remove_rows(&duplicates).map_err(storage)?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, Table, TableSchema};

    use super::{merge_validity, real};

    fn feed_table(time: f64, interval: f64) -> Table {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("TIME", PrimitiveType::Float64),
            ColumnSchema::scalar("INTERVAL", PrimitiveType::Float64),
        ])
        .expect("schema");
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time))),
                RecordField::new("INTERVAL", Value::Scalar(ScalarValue::Float64(interval))),
            ]))
            .expect("row");
        table
    }

    #[test]
    fn real_rejects_non_finite_values() {
        for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
            let row = RecordValue::new(vec![RecordField::new(
                "TIME",
                Value::Scalar(ScalarValue::Float64(bad)),
            )]);
            assert!(real(&row, "TIME").is_err());
        }
    }

    #[test]
    fn merge_validity_extends_range_and_rejects_overflow() {
        let mut table = feed_table(100.0, 10.0);
        merge_validity(&mut table, 0, (100.0, 10.0), (120.0, 10.0)).expect("merge");
        let row = table.row_accessor().row(0).expect("row");
        assert_eq!(real(row, "TIME").expect("time"), 110.0);
        assert_eq!(real(row, "INTERVAL").expect("interval"), 30.0);

        // Overflowing offset must error instead of writing NaN.
        assert!(merge_validity(&mut table, 0, (-f64::MAX, 10.0), (f64::MAX, 10.0)).is_err());
    }
}
