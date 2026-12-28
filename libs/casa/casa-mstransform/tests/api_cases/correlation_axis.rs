// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_core::{ArrayValue, Value};
use casa_ms::selection::{MsSelection, MsSelectionIndices};
use casa_ms::{MeasurementSet, MsError};
use casa_mstransform::tool_visibility::{
    VisibilityPolarization, VisibilityReadOptions, read_tool_visibility,
};

use super::common::create_two_polarization_fixture_ms;

fn select(ms: &MeasurementSet, expression: &str) -> VisibilityPolarization {
    let request = MsSelection {
        correlation: Some(expression.to_owned()),
        ..MsSelection::default()
    };
    let parsed = ms
        .parse_ms_tool_selection(&request, &mut MsSelectionIndices::default())
        .unwrap();
    VisibilityPolarization::stored(parsed.into_correlations())
}

#[test]
fn shared_axis_rejects_different_products_even_when_widths_match() {
    let dir = tempfile::tempdir().unwrap();
    // RR, RL, LR, LL on one description and XX, XY, YX, YY on the other.
    let path = create_two_polarization_fixture_ms(dir.path(), [9, 10, 11, 12], &[]);
    let ms = MeasurementSet::open(path).unwrap();
    let plan = select(&ms, "RR;XX");
    let read = |rows: &[usize], items: &[String]| {
        read_tool_visibility(
            ms.main_table(),
            &[],
            None,
            rows,
            items,
            Some(&ms),
            VisibilityReadOptions {
                polarization: Some(&plan),
                iterator_read: true,
                ..Default::default()
            },
        )
    };
    let items = ["data".to_owned(), "axis_info".to_owned()];
    for rows in [[0, 2], [2, 0]] {
        let err = read(&rows, &items).unwrap_err();
        assert!(
            matches!(err, MsError::InvalidInput(reason) if reason.contains("correlation types"))
        );
    }
    // The description outside the requested rows must not veto a label.
    for (row, expected) in [(0, "RR"), (2, "XX")] {
        let record = read(&[row], &items).unwrap();
        let Some(Value::Record(axis)) = record.get("axis_info") else {
            panic!("axis_info")
        };
        let Some(Value::Array(ArrayValue::String(labels))) = axis.get("corr_axis") else {
            panic!("corr_axis")
        };
        assert_eq!(labels[[0]], expected);
    }
    let record = read(&[2, 0], &items[..1]).unwrap();
    let Some(Value::Array(ArrayValue::Complex64(data))) = record.get("data") else {
        panic!("data")
    };
    assert_eq!([data[[0, 0, 0]].re, data[[0, 0, 1]].re], [128.0, 0.0]);
}

#[test]
fn shared_axis_uses_projected_order_instead_of_recorded_slots() {
    let dir = tempfile::tempdir().unwrap();
    let path = create_two_polarization_fixture_ms(dir.path(), [8, 7, 6, 5], &[]);
    let ms = MeasurementSet::open(path).unwrap();
    let read = |polarization: Option<&VisibilityPolarization>| {
        read_tool_visibility(
            ms.main_table(),
            &[],
            None,
            &[0, 2],
            &["data".to_owned(), "axis_info".to_owned()],
            Some(&ms),
            VisibilityReadOptions {
                polarization,
                ..Default::default()
            },
        )
    };
    let err = read(None).unwrap_err();
    assert!(matches!(err, MsError::InvalidInput(reason) if reason.contains("correlation types")));
    let record = read(Some(&select(&ms, "RR,LL"))).unwrap();
    let Some(Value::Record(axis)) = record.get("axis_info") else {
        panic!("axis_info")
    };
    let Some(Value::Array(ArrayValue::String(labels))) = axis.get("corr_axis") else {
        panic!("corr_axis")
    };
    assert_eq!(labels.iter().collect::<Vec<_>>(), ["RR", "LL"]);
    let Some(Value::Array(ArrayValue::Complex64(data))) = record.get("data") else {
        panic!("data")
    };
    // RR moves from slot zero to slot three, and LL moves the other way.
    assert_eq!([data[[0, 0, 0]].re, data[[1, 0, 0]].re], [0.0, 3.0]);
    assert_eq!([data[[0, 0, 1]].re, data[[1, 0, 1]].re], [131.0, 128.0]);
}
