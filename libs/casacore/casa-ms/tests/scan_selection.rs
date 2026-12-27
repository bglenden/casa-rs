// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_ms::{MeasurementSet, MeasurementSetBuilder, MsSelection, selection::MsSelectionIndices};
use casa_tables::{ColumnSchema, Table, TableSchema};

fn scan_ms() -> MeasurementSet {
    let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
    let schema = TableSchema::new(vec![ColumnSchema::scalar(
        "SCAN_NUMBER",
        PrimitiveType::Int32,
    )])
    .unwrap();
    let main = ms.main_table_mut();
    *main = Table::with_schema(schema);
    for scan in [5, 1, 2, 5, 3, 0, 1002, i32::MAX] {
        main.add_row(RecordValue::new(vec![RecordField::new(
            "SCAN_NUMBER",
            Value::Scalar(ScalarValue::Int32(scan)),
        )]))
        .unwrap();
    }
    ms
}

fn check_scan(ms: &MeasurementSet, text: &str, scans: &[i32], rows: &[usize]) {
    let mut selection = MsSelection::new();
    selection.scan = Some(text.into());
    let mut indices = MsSelectionIndices::default();
    let parsed = ms
        .parse_ms_tool_selection(&selection, &mut indices)
        .unwrap();
    assert_eq!(parsed.select_rows(ms).unwrap(), rows, "{text}");
    assert_eq!(indices.scan, scans, "{text}");
}

#[test]
fn scan_ids_follow_casa_grammar_while_rows_stay_in_table_order() {
    let ms = scan_ms();
    // CASA 6.7.6.14 msselectedindices preserves duplicates and defers
    // individual IDs, even when a comparison yields just one scan.
    check_scan(
        &ms,
        "5,1~2,3,>1&<3,5",
        &[1, 2, 2, 5, 3, 5],
        &[0, 1, 2, 3, 4],
    );
    check_scan(&ms, "5,<=0,3", &[0, 5, 3], &[0, 3, 4, 5]);
    check_scan(&ms, "5,3,5", &[5, 3, 5], &[0, 3, 4]);
    check_scan(&ms, "4", &[4], &[]);
}

#[test]
fn explicit_scan_upper_limit_is_distinct_from_open_comparison() {
    let ms = scan_ms();
    // Only an open comparison uses CASA's auxiliary scan list bound.
    // This bound does not constrain the predicate on MAIN.
    check_scan(&ms, ">1000", &[1001], &[6, 7]);
    check_scan(
        &ms,
        ">=2147483645&<=2147483647",
        &[i32::MAX - 2, i32::MAX - 1, i32::MAX],
        &[7],
    );
}
