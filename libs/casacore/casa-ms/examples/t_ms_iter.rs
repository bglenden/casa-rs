// SPDX-License-Identifier: LGPL-3.0-or-later
//! MS iteration and grouping demo.
//!
//! Creates an MS with multiple times, fields, and data descriptions, then
//! iterates with the canonical sort order (ARRAY_ID, FIELD_ID, DATA_DESC_ID,
//! TIME) and prints group keys and row counts.
//!
//! Also demonstrates custom grouping by FIELD_ID only.
//!
//! Cf. C++ `tMSIter`.

mod common;

use casa_core::{ScalarValue, Value};
use casa_ms::{MeasurementSet, MeasurementSetBuilder};
use common::add_main_row;

fn main() {
    println!("=== t_ms_iter: MeasurementSet iteration demo ===\n");

    let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).expect("create MS");

    // Build an MS with:
    //   2 fields (field 0 = calibrator, field 1 = target)
    //   2 data description IDs (different SPW/pol combos)
    //   3 time steps
    //   3 baselines (antennas 0-1, 0-2, 1-2)

    let integration = 10.0;
    let base_time = 59000.5 * 86400.0;
    let baselines: Vec<(i32, i32)> = vec![(0, 1), (0, 2), (1, 2)];

    // Insert rows: field 0 at times 0,1 then field 1 at times 0,1,2
    // with ddid 0 for field 0 and ddid 1 for field 1
    let scan_plan: Vec<(i32, i32, i32, usize)> = vec![
        // (field_id, ddid, scan, num_times)
        (0, 0, 1, 2), // calibrator: 2 time steps
        (1, 1, 2, 3), // target: 3 time steps
        (0, 0, 3, 1), // back to calibrator: 1 time step
    ];

    let mut total_rows = 0;
    for (field_id, ddid, scan, n_times) in &scan_plan {
        for t in 0..*n_times {
            let time = base_time
                + (total_rows as f64 / baselines.len() as f64) * integration
                + t as f64 * integration;
            for &(ant1, ant2) in &baselines {
                add_main_row(
                    &mut ms,
                    &[
                        ("ANTENNA1", Value::Scalar(ScalarValue::Int32(ant1))),
                        ("ANTENNA2", Value::Scalar(ScalarValue::Int32(ant2))),
                        ("FIELD_ID", Value::Scalar(ScalarValue::Int32(*field_id))),
                        ("DATA_DESC_ID", Value::Scalar(ScalarValue::Int32(*ddid))),
                        ("SCAN_NUMBER", Value::Scalar(ScalarValue::Int32(*scan))),
                        ("TIME", Value::Scalar(ScalarValue::Float64(time))),
                        ("ARRAY_ID", Value::Scalar(ScalarValue::Int32(0))),
                    ],
                );
                total_rows += 1;
            }
        }
    }

    println!("Created MS with {total_rows} rows\n");

    // ---- Canonical iteration ----
    println!("--- Canonical iteration (ARRAY_ID, FIELD_ID, DATA_DESC_ID, TIME) ---");
    let groups: Vec<_> = casa_ms::iter_ms(&ms).expect("iter").collect();
    println!("Number of groups: {}\n", groups.len());

    println!(
        "{:<8} {:<10} {:<12} {:<6}",
        "ARRAY", "FIELD", "DDID", "ROWS"
    );
    println!("{}", "-".repeat(40));
    for g in &groups {
        println!(
            "{:<8} {:<10} {:<12} {:<6}",
            g.array_id.map_or("?".to_string(), |v| v.to_string()),
            g.field_id.map_or("?".to_string(), |v| v.to_string()),
            g.data_desc_id.map_or("?".to_string(), |v| v.to_string()),
            g.row_indices.len()
        );
    }

    // ---- Custom grouping by FIELD_ID only ----
    println!("\n--- Custom grouping by FIELD_ID only ---");
    let field_groups: Vec<_> = casa_ms::iter_ms_by(&ms, &["FIELD_ID"])
        .expect("iter by field")
        .collect();
    println!("Number of field groups: {}\n", field_groups.len());

    println!("{:<10} {:<6}", "FIELD", "ROWS");
    println!("{}", "-".repeat(20));
    for g in &field_groups {
        println!(
            "{:<10} {:<6}",
            g.field_id.map_or("?".to_string(), |v| v.to_string()),
            g.row_indices.len()
        );
    }

    // ---- Group by SCAN_NUMBER ----
    println!("\n--- Custom grouping by SCAN_NUMBER ---");
    let scan_groups: Vec<_> = casa_ms::iter_ms_by(&ms, &["SCAN_NUMBER"])
        .expect("iter by scan")
        .collect();
    println!("Number of scan groups: {}\n", scan_groups.len());

    println!("{:<10} {:<6}", "SCAN", "ROWS");
    println!("{}", "-".repeat(20));
    for g in &scan_groups {
        // MsGroup only extracts known fields; read SCAN_NUMBER from first row
        let first_row = g.row_indices[0];
        let scan = ms
            .main_table()
            .cell_accessor(first_row, "SCAN_NUMBER")
            .and_then(|cell| cell.scalar())
            .ok()
            .and_then(|v| match v {
                &ScalarValue::Int32(s) => Some(s),
                _ => None,
            })
            .unwrap_or(-1);
        println!("{scan:<10} {:<6}", g.row_indices.len());
    }

    println!("\n=== t_ms_iter complete ===");
}
