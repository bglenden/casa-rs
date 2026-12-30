// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

#[test]
fn update_scales_signed_literals_before_storing_selected_cells() {
    let mut table = catalog_table();
    table.set_column_keywords(
        "flux",
        RecordValue::new(vec![
            RecordField::new(
                "QuantumUnits",
                Value::Array(ArrayValue::String(ndarray::arr1(&["Jy".into()]).into_dyn())),
            ),
            RecordField::new("UNIT", Value::Scalar(ScalarValue::String("s".into()))),
        ]),
    );
    table.set_column_keywords(
        "ra",
        RecordValue::new(vec![RecordField::new(
            "UNIT",
            Value::Scalar(ScalarValue::String("deg".into())),
        )]),
    );
    let stmt =
        taql::parse("UPDATE SET flux = -125mJy, ra = 3600s, dec = 4m WHERE id >= 25 LIMIT 2")
            .unwrap();
    let untouched = table.row_accessor().row(27).unwrap().clone();
    let result = taql::execute_for_tool(&stmt, &mut table).unwrap();
    assert_eq!(result.affected_rows, [25, 26]);
    assert_eq!(table.row_accessor().row(27).unwrap(), &untouched);
    let rows = table.row_accessor();
    for i in result.affected_rows {
        assert_eq!(
            rows.scalar_cell(i, "flux").unwrap(),
            &ScalarValue::Float64(-0.125)
        );
        let ScalarValue::Float64(ra) = rows.scalar_cell(i, "ra").unwrap() else {
            panic!("expected a double")
        };
        assert!((ra - 15.0).abs() < 1e-12);
        assert_eq!(
            rows.scalar_cell(i, "dec").unwrap(),
            &ScalarValue::Float64(4.0)
        );
    }
}

#[test]
fn update_rejects_incompatible_units_only_when_rows_match() {
    let mut table = catalog_table();
    table.set_column_keywords(
        "flux",
        RecordValue::new(vec![RecordField::new(
            "UNIT",
            Value::Scalar(ScalarValue::String("Hz".into())),
        )]),
    );
    // TaQL doesn't apply the general wavelength-to-frequency conversion.
    let original = table.row_accessor().row(1).unwrap().clone();
    assert!(matches!(
        table.execute_taql("UPDATE SET ra=99., flux=3m WHERE id=1"),
        Err(TableError::Taql(message)) if message.contains("Hz and m")
    ));
    assert_eq!(table.row_accessor().row(1).unwrap(), &original);
    assert!(matches!(
        table.execute_taql("UPDATE SET flux=3m WHERE id<0").unwrap(),
        TaqlResult::Update { rows_affected: 0 }
    ));
}
