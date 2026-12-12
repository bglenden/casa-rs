// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_observation::{
    DataGroupEntry, SigmaFallback, UvwFrame, VisibilityUnits, WeightRequest, WeightRule,
};

use casa_core::measures::direction::DirectionRef;

use super::{has_content, weight_source};

#[test]
fn spectral_content_can_be_evaluated_for_dynamic_virtual_arrays() {
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
    use casa_tables::{ColumnSchema, Table, TableOptions, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    let directory = tempfile::tempdir().unwrap();
    let origin_path = directory.path().join("origin");
    let spectra = ColumnSchema::array_variable("WEIGHT_SPECTRUM", PrimitiveType::Float32, Some(2));
    let mut origin = Table::with_schema(TableSchema::new(vec![spectra.clone()]).unwrap());
    let values = |shape: [usize; 2]| {
        Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&shape), 1.0)))
    };
    for shape in [[2, 0], [2, 7]] {
        origin
            .add_row(RecordValue::new(vec![RecordField::new(
                "WEIGHT_SPECTRUM",
                values(shape),
            )]))
            .unwrap();
    }
    origin.add_row(RecordValue::default()).unwrap();
    origin.save(TableOptions::new(&origin_path)).unwrap();

    for computed in [false, true] {
        let path = directory
            .path()
            .join(if computed { "computed" } else { "indexed" });
        let backing = if computed {
            ColumnSchema::array_variable("samples", PrimitiveType::Float32, Some(2))
        } else {
            ColumnSchema::scalar("source_row", PrimitiveType::Int32)
        };
        let mut source =
            Table::with_schema(TableSchema::new(vec![spectra.clone(), backing]).unwrap());
        if computed {
            source
                .bind_taql_column("WEIGHT_SPECTRUM", "samples")
                .unwrap();
            for shape in [[2, 0], [2, 7]] {
                source
                    .add_row(RecordValue::new(vec![RecordField::new(
                        "samples",
                        values(shape),
                    )]))
                    .unwrap();
            }
        } else {
            source
                .bind_forward_column_indexed("WEIGHT_SPECTRUM", &origin_path, "source_row")
                .unwrap();
            for row in [1, 0, 2, i32::MAX] {
                source
                    .add_row(RecordValue::new(vec![RecordField::new(
                        "source_row",
                        Value::Scalar(ScalarValue::Int32(row)),
                    )]))
                    .unwrap();
            }
        }
        source.save(TableOptions::new(&path)).unwrap();
        let reopened = Table::open(TableOptions::new(&path)).unwrap();
        let column = reopened.column_accessor("WEIGHT_SPECTRUM").unwrap();
        if computed {
            assert!(!column.array_cell_has_content_uncached(0).unwrap());
            assert!(column.array_cell_has_content_uncached(1).unwrap());
        } else {
            assert!(column.array_cell_has_content_uncached(0).unwrap());
            assert!(!column.array_cell_has_content_uncached(1).unwrap());
            assert!(!column.array_cell_has_content_uncached(2).unwrap());
            assert!(!column.array_cell_has_content_uncached(3).unwrap());
            let cells = column.array_cells_owned_uncached(&[0, 1, 2, 3]).unwrap();
            assert_eq!(cells[0].as_ref().unwrap().shape(), &[2, 7]);
            assert_eq!(cells[1].as_ref().unwrap().shape(), &[2, 0]);
            assert!(cells[2].is_none() && cells[3].is_none());
        }
        assert_eq!(
            has_content(&reopened, "WEIGHT_SPECTRUM", 0, &mut |_| Ok(())).unwrap(),
            !computed
        );
        assert_eq!(
            has_content(&reopened, "WEIGHT_SPECTRUM", 1, &mut |_| Ok(())).unwrap(),
            computed
        );
    }
}

/// CASA's rule: per-channel sigmas only when MAIN has both
/// `SIGMA_SPECTRUM` and `WEIGHT_SPECTRUM`, else `SIGMA`; stored weights
/// are the group's.
#[test]
fn sigma_weights_follow_casas_column_rule() {
    let group = DataGroupEntry {
        name: "base".to_string(),
        visibilities: "DATA".to_string(),
        flags: "FLAG".to_string(),
        weights: "WEIGHT_SPECTRUM".to_string(),
        uvw: "UVW".to_string(),
        units: VisibilityUnits::Undeclared,
        uvw_frame: UvwFrame {
            effective: DirectionRef::J2000,
            stored_label: None,
        },
    };
    let sigma = WeightRequest::InverseSigmaSquared {
        fallback: SigmaFallback::Refuse,
    };
    let cases = [
        (true, true, "SIGMA_SPECTRUM", true),
        (true, false, "SIGMA", false),
        (false, true, "SIGMA", false),
        (false, false, "SIGMA", false),
    ];
    for (weights, sigmas, variable, per_channel) in cases {
        let source = weight_source(sigma, &group, weights, sigmas);
        assert_eq!(source.rule, WeightRule::InverseSigmaSquared);
        assert_eq!(
            (source.variable.as_str(), source.per_channel),
            (variable, per_channel),
            "WEIGHT_SPECTRUM {weights}, SIGMA_SPECTRUM {sigmas}"
        );
    }
    let stored = weight_source(WeightRequest::Stored, &group, true, true);
    assert_eq!(
        (stored.rule, stored.variable.as_str(), stored.per_channel),
        (WeightRule::Stored, "WEIGHT_SPECTRUM", true)
    );
}

#[test]
fn spectral_flag_probe_propagates_admission_refusal() {
    use super::ObservationError;
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
    use ndarray::{ArrayD, IxDyn};
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("weights");
    let mut main = Table::with_schema(
        TableSchema::new(vec![
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(2)),
            ColumnSchema::array_variable("WEIGHT_SPECTRUM", PrimitiveType::Float32, Some(2)),
        ])
        .unwrap(),
    );
    main.bind_taql_column("WEIGHT_SPECTRUM", "array(1.0, 2, nfalse(FLAG))")
        .unwrap();
    for flag in [true, false] {
        let flags = ArrayD::from_elem(IxDyn(&[2, 8192]), flag);
        main.add_row(RecordValue::new(vec![RecordField::new(
            "FLAG",
            Value::Array(ArrayValue::Bool(flags)),
        )]))
        .unwrap();
    }
    main.save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    let table = Table::open(TableOptions::new(&path)).unwrap();
    for row in 0..2 {
        let denied = has_content(&table, "WEIGHT_SPECTRUM", row, &mut |required| {
            Err(ObservationError::OverBudget {
                what: "flag cell",
                required,
                budget: 0,
            })
        });
        assert!(
            matches!(denied, Err(ObservationError::OverBudget{required,..}) if required >= 2*8192)
        );
        assert_eq!(
            has_content(&table, "WEIGHT_SPECTRUM", row, &mut |_| Ok(())).unwrap(),
            row == 1
        );
    }
}
