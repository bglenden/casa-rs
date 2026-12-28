// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;
use crate::schema::SubtableId;
use crate::test_helpers::{default_value, default_value_for_def};

fn add_selection_test_fields(ms: &mut MeasurementSet, count: usize) {
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};
    for id in 0..count {
        let fields = crate::schema::field::REQUIRED_COLUMNS
            .iter()
            .map(|column| {
                let value = match column.name {
                    "NAME" => Value::Scalar(ScalarValue::String(format!("field-{id}"))),
                    "SOURCE_ID" => Value::Scalar(ScalarValue::Int32(-1)),
                    "DELAY_DIR" | "PHASE_DIR" | "REFERENCE_DIR" => {
                        Value::Array(ArrayValue::Float64(ndarray::ArrayD::zeros(vec![2, 1])))
                    }
                    _ => default_value_for_def(column),
                };
                RecordField::new(column.name, value)
            })
            .collect();
        ms.subtable_mut(SubtableId::Field)
            .unwrap()
            .add_row(RecordValue::new(fields))
            .unwrap();
    }
}

fn apply_for_test(selection: &MsSelection, ms: &MeasurementSet) -> Vec<usize> {
    selection.compile(ms).unwrap().apply(ms).unwrap()
}

#[test]
fn empty_selection_selects_all() {
    let sel = MsSelection::new();
    assert_eq!(sel.to_taql(), "SELECT *");
}

#[test]
fn first_match_stops_before_loading_later_uv_blocks() {
    use casa_core::{PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, TableSchema};

    let mut ms = MeasurementSet::create_memory(crate::MeasurementSetBuilder::new()).unwrap();
    let main = ms.main_table_mut();
    let schema = TableSchema::new(vec![ColumnSchema::array_variable(
        "UVW",
        PrimitiveType::Float64,
        Some(1),
    )])
    .unwrap();
    *main = Table::with_schema(schema);
    let uvws: [&[f64]; 2] = [&[3.0, 4.0, 0.0], &[1.0, 2.0]];
    for uvw in uvws {
        main.add_row(RecordValue::new(vec![RecordField::new(
            "UVW",
            Value::Array(ArrayValue::Float64(ndarray::arr1(uvw).into_dyn())),
        )]))
        .unwrap();
    }
    let selection = CompiledMsSelection {
        casa_uv: Some(uv_expr::UvDistanceSelection::parse(&ms, "<10m").unwrap()),
        ..CompiledMsSelection::default()
    };
    assert_eq!(
        selection
            .first_match(&ms, Some(1), SelectionWork::default())
            .unwrap(),
        Some(0)
    );
    assert!(
        selection
            .clone()
            .apply_internal(&ms, Some(1), false, SelectionWork::default())
            .is_err()
    );
}

#[test]
fn row_block_budget_rejects_one_byte_below_one_row() {
    let error = plan_selected_row_blocks(
        &[3],
        MsSelectionIoBudget {
            available_bytes: 7,
            maximum_live_blocks: 1,
            requested_bytes_per_row: 8,
            storage_alignment_rows: None,
        },
    )
    .expect_err("one row cannot fit");
    assert!(matches!(error, MsSelectionError::InsufficientBudget { .. }));
}

#[test]
fn row_block_budget_accepts_at_and_above_one_row() {
    for available_bytes in [8, 9] {
        let blocks = plan_selected_row_blocks(
            &[3, 5],
            MsSelectionIoBudget {
                available_bytes,
                maximum_live_blocks: 1,
                requested_bytes_per_row: 8,
                storage_alignment_rows: None,
            },
        )
        .expect("one-row blocks fit");
        assert_eq!(blocks.len(), 2);
        assert!(blocks.iter().all(|block| block.planned_bytes == 8));
    }
}

#[test]
fn row_block_budget_aligns_without_exceeding_budget() {
    let blocks = plan_selected_row_blocks(
        &(0..9).collect::<Vec<_>>(),
        MsSelectionIoBudget {
            available_bytes: 100,
            maximum_live_blocks: 1,
            requested_bytes_per_row: 10,
            storage_alignment_rows: Some(4),
        },
    )
    .expect("aligned blocks");
    assert_eq!(
        blocks
            .iter()
            .map(|block| block.selected_row_count)
            .collect::<Vec<_>>(),
        vec![8, 1]
    );
    assert!(blocks.iter().all(|block| block.planned_bytes <= 100));
}

#[test]
fn empty_selection_needs_no_row_budget() {
    let blocks = plan_selected_row_blocks(
        &[],
        MsSelectionIoBudget {
            available_bytes: 0,
            maximum_live_blocks: 1,
            requested_bytes_per_row: usize::MAX,
            storage_alignment_rows: None,
        },
    )
    .expect("empty selection");
    assert!(blocks.is_empty());
}

#[test]
fn maximum_row_size_uses_checked_one_row_blocks() {
    let blocks = plan_selected_row_blocks(
        &[usize::MAX],
        MsSelectionIoBudget {
            available_bytes: usize::MAX,
            maximum_live_blocks: 1,
            requested_bytes_per_row: usize::MAX,
            storage_alignment_rows: None,
        },
    )
    .expect("maximum-sized row budget");
    assert_eq!(blocks[0].planned_bytes, usize::MAX);
}

#[test]
fn read_plan_covers_zero_one_wide_and_overflow_workloads() {
    let zero = MsReadPlan::new(
        0,
        MsSelectionIoBudget {
            available_bytes: 0,
            maximum_live_blocks: 1,
            requested_bytes_per_row: 8,
            storage_alignment_rows: None,
        },
    )
    .expect("zero-row plan");
    assert_eq!(zero.rows_per_block, 0);

    let one = MsReadPlan::new(
        1,
        MsSelectionIoBudget {
            available_bytes: 8,
            maximum_live_blocks: 1,
            requested_bytes_per_row: 8,
            storage_alignment_rows: None,
        },
    )
    .expect("one-row plan");
    assert_eq!(one.rows_per_block, 1);
    assert_eq!(one.bytes_per_block, 8);

    let constrained = MsReadPlan::new(
        1_000,
        MsSelectionIoBudget {
            available_bytes: 1_024,
            maximum_live_blocks: 2,
            requested_bytes_per_row: 128,
            storage_alignment_rows: Some(2),
        },
    )
    .expect("constrained plan");
    assert_eq!(constrained.rows_per_block, 4);

    let error = MsReadPlan::new(
        usize::MAX,
        MsSelectionIoBudget {
            available_bytes: usize::MAX,
            maximum_live_blocks: 1,
            requested_bytes_per_row: usize::MAX / 2 + 1,
            storage_alignment_rows: None,
        },
    )
    .expect("one row fits without overflow");
    assert_eq!(error.rows_per_block, 1);
}

#[test]
fn field_selection() {
    let sel = MsSelection::new().field(&[0, 1]);
    assert_eq!(sel.to_taql(), "SELECT * WHERE FIELD_ID IN [0,1]");
}

#[test]
fn combined_selection() {
    let sel = MsSelection::new().field(&[0]).scan(&[1, 2, 3]);
    let taql = sel.to_taql();
    assert!(taql.contains("FIELD_ID IN [0]"));
    assert!(taql.contains("SCAN_NUMBER IN [1,2,3]"));
    assert!(taql.contains(" AND "));
}

#[test]
fn time_range_selection() {
    let sel = MsSelection::new().time_range(1000.0, 2000.0);
    let taql = sel.to_taql();
    assert!(taql.contains("TIME>=1000"));
    assert!(taql.contains("TIME<=2000"));
}

#[test]
fn antenna_selection() {
    let sel = MsSelection::new().antenna(&[0, 1]);
    let taql = sel.to_taql();
    assert!(taql.contains("ANTENNA1 IN [0,1]"));
    assert!(taql.contains("ANTENNA2 IN [0,1]"));
}

#[test]
fn baseline_selection() {
    let sel = MsSelection::new().baseline(&[(0, 1), (2, 3)]);
    let taql = sel.to_taql();
    assert!(taql.contains("ANTENNA1==0 AND ANTENNA2==1"));
    assert!(taql.contains("ANTENNA1==2 AND ANTENNA2==3"));
    assert!(taql.contains("ANTENNA1==3 AND ANTENNA2==2"));
}

#[test]
fn raw_taql_expression() {
    let sel = MsSelection::new().taql("UVW[0] > 100").taql("TIME > 0");
    let taql = sel.to_taql();
    assert!(taql.contains("(UVW[0] > 100)"));
    assert!(taql.contains("(TIME > 0)"));
}

#[test]
fn data_description_selection() {
    let sel = MsSelection::new().data_description(&[2, 4]);
    let taql = sel.to_taql();
    assert!(taql.contains("DATA_DESC_ID IN [2,4]"));
}

#[test]
fn state_selection() {
    let sel = MsSelection::new().state(&[1, 5]);
    let taql = sel.to_taql();
    assert!(taql.contains("STATE_ID IN [1,5]"));
}

#[test]
fn tool_field_selection_keeps_duplicate_names_and_unused_catalogue_ids() {
    use crate::subtable_rows::{i, row_from_defs};

    let mut ms = MeasurementSet::create_memory(crate::MeasurementSetBuilder::new()).unwrap();
    let names = [
        "PhaseCal",
        "Target",
        "TargetNorth",
        "Bandpass",
        "Target",
        "TargetSouth",
        "Unused",
    ];
    add_selection_test_fields(&mut ms, names.len());
    let mut fields = ms.field_mut().unwrap();
    for (id, name) in names.into_iter().enumerate() {
        fields.set_string(id, "NAME", name).unwrap();
    }
    for id in [4, 0, 1, 2, 5, 4, 3, 1] {
        ms.main_table_mut()
            .add_row(row_from_defs(
                crate::schema::main_table::REQUIRED_COLUMNS,
                &[("FIELD_ID", i(id))],
            ))
            .unwrap();
    }

    // FIELD IDs come from the catalogue. MAIN rows retain their original order and multiplicity.
    let mut indices = MsSelectionIndices::default();
    for (selector, ids, rows) in [
        ("Target", &[1, 4][..], &[0, 2, 5, 7][..]),
        ("4", &[4], &[0, 5]),
        ("Target*,4,Target", &[1, 2, 4, 5], &[0, 2, 3, 4, 5, 7]),
        ("6,Target", &[1, 4, 6], &[0, 2, 5, 7]),
        ("Unused", &[6], &[]),
    ] {
        let request = MsSelection {
            field: Some(selector.into()),
            ..MsSelection::default()
        };
        let parsed = ms.parse_ms_tool_selection(&request, &mut indices).unwrap();
        assert_eq!(indices.field, ids, "{selector}");
        assert_eq!(parsed.select_rows(&ms).unwrap(), rows, "{selector}");
    }
}

#[test]
fn field_edits_use_catalogue_matches_even_for_wide_numeric_ranges() {
    use casa_core::{ScalarValue, Value};
    let mut ms =
        MeasurementSet::create_memory(crate::builder::MeasurementSetBuilder::new()).unwrap();
    add_selection_test_fields(&mut ms, 1);
    let fields = ms.subtable_mut(SubtableId::Field).unwrap();
    for (name, text) in [("NAME", "123"), ("CODE", "456")] {
        fields
            .row_accessor_mut()
            .set_cell(0, name, Value::Scalar(ScalarValue::String(text.to_owned())))
            .unwrap();
    }
    let check = |value: &str| {
        validate_ms_selector_edit(
            &ms,
            MsSelectorKind::Field,
            value,
            MsSelectorEditContext::default(),
        )
    };
    for value in ["0~2147483647", "0,999", "123", "456", "1~124"] {
        check(value).unwrap();
        assert_eq!(ms.resolve_field_selector(value).unwrap(), [0], "{value}");
    }
    for value in ["999", "999~2147483647", "5~1", "0,,1"] {
        assert!(check(value).is_err(), "{value}");
    }
}

#[test]
fn unmatched_numeric_fields_select_no_rows_in_structured_and_taql_paths() {
    let mut ms =
        MeasurementSet::create_memory(crate::builder::MeasurementSetBuilder::new()).unwrap();
    add_selection_test_fields(&mut ms, 1);
    let fields = ms
        .main_table()
        .schema()
        .unwrap()
        .columns()
        .iter()
        .map(|column| casa_core::RecordField::new(column.name(), default_value(column.name())))
        .collect();
    ms.main_table_mut()
        .add_row(casa_core::RecordValue::new(fields))
        .unwrap();
    for selector in ["999", "9~2147483647"] {
        let request = MsSelection {
            field: Some(selector.to_string()),
            ..MsSelection::new()
        };
        let compiled = request.compile(&ms).unwrap();
        assert_eq!(compiled.to_taql(), "SELECT * WHERE FALSE");
        assert!(compiled.apply(&ms).unwrap().is_empty());
        let with_taql = request.taql("FIELD_ID == 0").compile(&ms).unwrap();
        assert!(with_taql.apply(&ms).unwrap().is_empty());
        assert!(ms.resolve_field_selector(selector).is_err());
    }
    for selector in [None, Some("".to_string()), Some(" ".to_string())] {
        let request = MsSelection {
            field: selector,
            ..MsSelection::new()
        };
        assert_eq!(apply_for_test(&request, &ms), vec![0]);
        assert_eq!(apply_for_test(&request.taql("FIELD_ID == 0"), &ms), vec![0]);
    }
}

#[test]
fn apply_field_selection() {
    use crate::builder::MeasurementSetBuilder;
    use crate::test_helpers::default_value;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
    add_selection_test_fields(&mut ms, 3);

    // Add rows with different FIELD_IDs
    let schema = ms.main_table().schema().unwrap().clone();
    for field_id in [0, 0, 1, 1, 2] {
        let fields: Vec<RecordField> = schema
            .columns()
            .iter()
            .map(|col| {
                if col.name() == "FIELD_ID" {
                    RecordField::new("FIELD_ID", Value::Scalar(ScalarValue::Int32(field_id)))
                } else {
                    RecordField::new(col.name(), default_value(col.name()))
                }
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();
    }

    let sel = MsSelection::new().field(&[0, 1]);
    let rows = apply_for_test(&sel, &ms);
    assert_eq!(rows.len(), 4);
}

#[test]
fn apply_time_range_selection() {
    use crate::builder::MeasurementSetBuilder;
    use crate::test_helpers::default_value;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();

    let schema = ms.main_table().schema().unwrap().clone();
    for time in [100.0, 200.0, 300.0, 400.0, 500.0] {
        let fields: Vec<RecordField> = schema
            .columns()
            .iter()
            .map(|col| {
                if col.name() == "TIME" {
                    RecordField::new("TIME", Value::Scalar(ScalarValue::Float64(time)))
                } else {
                    RecordField::new(col.name(), default_value(col.name()))
                }
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();
    }

    let sel = MsSelection::new().time_range(200.0, 400.0);
    let rows = apply_for_test(&sel, &ms);
    assert_eq!(rows.len(), 3);
}

#[test]
fn tool_baselines_keep_first_orientation_and_select_both_row_orders() {
    use crate::subtable_rows::{i, row_from_defs};

    let mut ms = MeasurementSet::create_memory(crate::MeasurementSetBuilder::new()).unwrap();
    for (name, station) in [("ea01", "W01"), ("ea02", "W02"), ("ea03", "W03")] {
        ms.antenna_mut()
            .unwrap()
            .add_antenna(
                name,
                station,
                "GROUND-BASED",
                "ALT-AZ",
                [0.0; 3],
                [0.0; 3],
                25.0,
            )
            .unwrap();
    }
    for (first, second) in [(0, 2), (2, 2), (2, 0), (1, 2), (0, 0), (1, 1), (0, 2)] {
        ms.main_table_mut()
            .add_row(row_from_defs(
                crate::schema::main_table::REQUIRED_COLUMNS,
                &[("ANTENNA1", i(first)), ("ANTENNA2", i(second))],
            ))
            .unwrap();
    }

    let select = |selector: &str| {
        let request = MsSelection {
            antenna: Some(selector.into()),
            ..MsSelection::default()
        };
        let mut indices = MsSelectionIndices::default();
        let parsed = ms.parse_ms_tool_selection(&request, &mut indices).unwrap();
        (indices, parsed.select_rows(&ms).unwrap())
    };

    // The tool reports each pair once in selector order. MAIN keeps every matching row.
    let (pair, rows) = select("ea03&ea01");
    assert_eq!(pair.antenna1, [2]);
    assert_eq!(pair.antenna2, [0]);
    assert_eq!(pair.baselines.unwrap(), [[2, 0]]);
    assert_eq!(rows, [0, 2, 6]);

    let (cross, rows) = select("ea03,ea01&");
    assert_eq!(cross.baselines.unwrap(), [[2, 0]]);
    assert_eq!(rows, [0, 2, 6]);

    let (both, rows) = select("ea03,ea01&&");
    assert_eq!(both.antenna1, [2, 0]);
    assert_eq!(both.antenna2, [2, 0]);
    assert_eq!(both.baselines.unwrap(), [[2, 2], [2, 0], [0, 0]]);
    assert_eq!(rows, [0, 1, 2, 4, 6]);
}

#[test]
fn apply_antenna_name_selection() {
    use crate::builder::MeasurementSetBuilder;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();

    // Add antennas
    {
        let mut ant = ms.antenna_mut().unwrap();
        ant.add_antenna(
            "VLA01",
            "N01",
            "GROUND-BASED",
            "ALT-AZ",
            [0.0; 3],
            [0.0; 3],
            25.0,
        )
        .unwrap();
        ant.add_antenna(
            "VLA02",
            "N02",
            "GROUND-BASED",
            "ALT-AZ",
            [0.0; 3],
            [0.0; 3],
            25.0,
        )
        .unwrap();
        ant.add_antenna(
            "VLA03",
            "N03",
            "GROUND-BASED",
            "ALT-AZ",
            [0.0; 3],
            [0.0; 3],
            25.0,
        )
        .unwrap();
    }

    // Add rows referencing different antennas
    let schema = ms.main_table().schema().unwrap().clone();
    for (ant1, ant2) in [(0, 1), (0, 2), (1, 2)] {
        let fields: Vec<RecordField> = schema
            .columns()
            .iter()
            .map(|col| match col.name() {
                "ANTENNA1" => RecordField::new("ANTENNA1", Value::Scalar(ScalarValue::Int32(ant1))),
                "ANTENNA2" => RecordField::new("ANTENNA2", Value::Scalar(ScalarValue::Int32(ant2))),
                name => RecordField::new(name, default_value(name)),
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();
    }

    let sel = MsSelection::new().antenna_name(&["VLA01"]);
    let rows = apply_for_test(&sel, &ms);
    // VLA01 is antenna 0, which appears in rows 0 (ant1=0) and 1 (ant1=0)
    assert_eq!(rows.len(), 2);
    let compiled = sel.compile(&ms).unwrap();
    assert!(compiled.to_taql().contains("ANTENNA1 IN [0]"));
    for name in ["missing", "VLA01,missing", "VLA01&&missing", "missing&&2"] {
        let err = validate_ms_selector_edit(
            &ms,
            MsSelectorKind::Antenna,
            name,
            MsSelectorEditContext::default(),
        )
        .unwrap_err();
        assert!(err.to_string().contains("missing"));
    }
    let pair = MsSelection::new().antenna_name(&["VLA01&&VLA03", "VLA02&&2"]);
    assert_eq!(apply_for_test(&pair, &ms), [1, 2]);
    let all = MsSelection::new().antenna_name(&["VLA01", "VLA03", "VLA01"]);
    assert_eq!(apply_for_test(&all, &ms), [0, 1, 2]);

    assert_eq!(
        apply_for_test(&MsSelection::new().baseline(&[(2, 0)]), &ms),
        [1]
    );
    ms.antenna_mut().unwrap().put_name(1, "VLA01").unwrap();
    for selector in ["VLA01&&2", "VLA03&&VLA01"] {
        let sel = MsSelection::new().antenna_name(&[selector]);
        assert_eq!(apply_for_test(&sel, &ms), [1, 2]);
        let taql = sel.compile(&ms).unwrap().to_taql();
        assert!(taql.contains("ANTENNA1 IN [0,1]"));
        assert!(taql.contains("ANTENNA2 IN [0,1]"));
    }
    let same = MsSelection::new().antenna_name(&["VLA01&&VLA01"]);
    assert_eq!(apply_for_test(&same, &ms), [0]);

    {
        let mut antennas = ms.antenna_mut().unwrap();
        antennas.put_station(0, "WEST").unwrap();
        antennas.put_station(1, "WEST").unwrap();
        antennas.put_station(2, "VLA01").unwrap();
    }
    let by_station = MsSelection::new().antenna_name(&["WEST&&VLA03"]);
    assert_eq!(apply_for_test(&by_station, &ms), [1, 2]);
    // A station named VLA01 cannot expand the exact VLA01 name match.
    assert_eq!(apply_for_test(&same, &ms), [0]);
    let combined = MsSelection::new().antenna_name(&["VLA01&&WEST"]);
    assert_eq!(apply_for_test(&combined, &ms), [0]);
}

#[test]
fn apply_spw_selection_without_matching_ddid_returns_no_rows() {
    use crate::builder::MeasurementSetBuilder;
    use crate::schema;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();

    let dd_fields: Vec<RecordField> = schema::data_description::REQUIRED_COLUMNS
        .iter()
        .map(|col| match col.name {
            "SPECTRAL_WINDOW_ID" => {
                RecordField::new(col.name, Value::Scalar(ScalarValue::Int32(0)))
            }
            "POLARIZATION_ID" => RecordField::new(col.name, Value::Scalar(ScalarValue::Int32(0))),
            "FLAG_ROW" => RecordField::new(col.name, Value::Scalar(ScalarValue::Bool(false))),
            _ => RecordField::new(col.name, default_value_for_def(col)),
        })
        .collect();
    ms.subtable_mut(SubtableId::DataDescription)
        .unwrap()
        .add_row(RecordValue::new(dd_fields))
        .unwrap();

    let schema = ms.main_table().schema().unwrap().clone();
    let row_fields: Vec<RecordField> = schema
        .columns()
        .iter()
        .map(|col| match col.name() {
            "DATA_DESC_ID" => RecordField::new(col.name(), Value::Scalar(ScalarValue::Int32(7))),
            name => RecordField::new(name, default_value(name)),
        })
        .collect();
    ms.main_table_mut()
        .add_row(RecordValue::new(row_fields))
        .unwrap();

    let missing = ms
        .resolve_selection(
            &MsSelection::new().spw(&[7]),
            default_selection_budget().unwrap(),
        )
        .unwrap();
    assert!(missing.selected_rows.is_empty());
    assert_eq!(missing.taql_predicate, "SELECT * WHERE FALSE");

    let broad = MsSelection::new()
        .spw_selector("0~2147483647:2~3,0:1")
        .unwrap();
    assert_eq!(
        broad.to_taql(),
        "SELECT * WHERE ((DATA_DESC_ID >= 0 AND DATA_DESC_ID <= 2147483647) OR DATA_DESC_ID IN [0])"
    );
    let resolved = ms
        .resolve_selection(&broad, default_selection_budget().unwrap())
        .unwrap();
    assert_eq!(
        resolved.taql_predicate,
        "SELECT * WHERE DATA_DESC_ID IN [0]"
    );
    assert_eq!(resolved.channel_selections.len(), 1);
    assert_eq!(
        resolved.channel_selections[&0].indices(4).unwrap(),
        [2, 3, 1]
    );

    let disjoint = MsSelection::new().spw(&[0]).data_description(&[7]);
    let resolved = ms
        .resolve_selection(&disjoint, default_selection_budget().unwrap())
        .unwrap();
    assert!(resolved.selected_rows.is_empty());
    assert_eq!(
        resolved.taql_predicate,
        "SELECT * WHERE DATA_DESC_ID IN [0] AND DATA_DESC_ID IN [7]"
    );
}

#[test]
fn spw_selector_preserves_channel_selection_for_array_cell_consumers() {
    let selection = MsSelection::new().spw_selector("0:82~89,2").unwrap();

    assert!(selection.channel_selection_for_spw(2).is_none());
    let channels = selection
        .channel_selection_for_spw(0)
        .expect("spw 0 channel selector")
        .indices(166)
        .expect("expand channels");
    assert_eq!(channels, (82..=89).collect::<Vec<_>>());
}

#[test]
fn apply_field_and_spw_selection_returns_only_intersection() {
    use crate::builder::MeasurementSetBuilder;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
    add_selection_test_fields(&mut ms, 2);

    ms.subtable_mut(SubtableId::DataDescription)
        .unwrap()
        .add_row(RecordValue::new(vec![
            RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]))
        .unwrap();
    ms.subtable_mut(SubtableId::DataDescription)
        .unwrap()
        .add_row(RecordValue::new(vec![
            RecordField::new("SPECTRAL_WINDOW_ID", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("POLARIZATION_ID", Value::Scalar(ScalarValue::Int32(0))),
            RecordField::new("FLAG_ROW", Value::Scalar(ScalarValue::Bool(false))),
        ]))
        .unwrap();

    let schema = ms.main_table().schema().unwrap().clone();
    for (field_id, data_desc_id) in [(0, 0), (0, 1), (1, 0), (1, 1)] {
        let row_fields: Vec<RecordField> = schema
            .columns()
            .iter()
            .map(|col| match col.name() {
                "FIELD_ID" => {
                    RecordField::new(col.name(), Value::Scalar(ScalarValue::Int32(field_id)))
                }
                "DATA_DESC_ID" => {
                    RecordField::new(col.name(), Value::Scalar(ScalarValue::Int32(data_desc_id)))
                }
                name => RecordField::new(name, default_value(name)),
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(row_fields))
            .unwrap();
    }

    let rows = apply_for_test(&MsSelection::new().field(&[0]).spw(&[1]), &ms);
    assert_eq!(rows, vec![1]);
}

#[test]
fn numeric_row_filters_intersect_intent_and_polarization_ids() {
    use crate::builder::MeasurementSetBuilder;
    use casa_core::{RecordField, RecordValue, ScalarValue, Value};

    let mut ms = MeasurementSet::create_memory(MeasurementSetBuilder::new()).unwrap();
    let schema = ms.main_table().schema().unwrap().clone();
    for id in [0, 1, 2, 4] {
        let fields = schema
            .columns()
            .iter()
            .map(|col| {
                let name = col.name();
                let value = match name {
                    "DATA_DESC_ID" | "STATE_ID" | "OBSERVATION_ID" | "ARRAY_ID" | "SCAN_NUMBER" => {
                        Value::Scalar(ScalarValue::Int32(id))
                    }
                    _ => default_value(name),
                };
                RecordField::new(name, value)
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();
    }
    let request = MsSelection {
        state: Some("1~2147483647".to_string()),
        data_description: Some("0~2147483647".to_string()),
        scan: Some("2147483647~0".to_string()),
        observation: Some("0,2~2147483647".to_string()),
        array: Some("0~2,4".to_string()),
        ..MsSelection::default()
    };
    assert!(!request.to_taql().contains('~'));
    let compiled = request.compile(&ms).unwrap();
    assert_eq!(compiled.apply(&ms).unwrap(), [2, 3]);
    // These lists are what the intent and correlation parsers resolve.
    let filtered = compiled
        .clone()
        .state(&[0, 2, 4])
        .data_description(&[0, 1, 2]);
    assert_eq!(filtered.apply(&ms).unwrap(), [2]);
    let taql = filtered.to_taql();
    assert_eq!(
        apply_for_test(
            &MsSelection::new().taql(taql.strip_prefix("SELECT * WHERE ").unwrap()),
            &ms
        ),
        [2]
    );
    let disjoint = compiled.state(&[0]);
    assert!(disjoint.apply(&ms).unwrap().is_empty());
    assert!(disjoint.to_taql().contains("FALSE"));
}

#[test]
fn tool_correlations_follow_each_description_on_a_shared_window() {
    use crate::schema;
    use crate::subtable_rows::{f, f64_array, i, i32_array, row_from_defs};

    let mut ms = MeasurementSet::create_memory(crate::MeasurementSetBuilder::new()).unwrap();
    for frequency in [1.25e9, 1.35e9, 1.45e9] {
        ms.subtable_mut(SubtableId::SpectralWindow)
            .unwrap()
            .add_row(row_from_defs(
                schema::spectral_window::REQUIRED_COLUMNS,
                &[
                    ("NUM_CHAN", i(1)),
                    ("CHAN_FREQ", f64_array(&[frequency], vec![1])),
                    ("CHAN_WIDTH", f64_array(&[1.0e6], vec![1])),
                    ("REF_FREQUENCY", f(frequency)),
                    ("TOTAL_BANDWIDTH", f(1.0e6)),
                ],
            ))
            .unwrap();
    }
    // XX,YY and YY,YX,XY,XX store the same parallel hands in opposite order.
    for codes in [&[9, 12][..], &[12, 11, 10, 9], &[5, 8]] {
        ms.subtable_mut(SubtableId::Polarization)
            .unwrap()
            .add_row(row_from_defs(
                schema::polarization::REQUIRED_COLUMNS,
                &[
                    ("NUM_CORR", i(i32::try_from(codes.len()).unwrap())),
                    ("CORR_TYPE", i32_array(codes, vec![codes.len()])),
                ],
            ))
            .unwrap();
    }
    for (window, polarization) in [(2, 1), (0, 0), (1, 2), (2, 0), (0, 1), (1, 1)] {
        ms.subtable_mut(SubtableId::DataDescription)
            .unwrap()
            .add_row(row_from_defs(
                schema::data_description::REQUIRED_COLUMNS,
                &[
                    ("SPECTRAL_WINDOW_ID", i(window)),
                    ("POLARIZATION_ID", i(polarization)),
                ],
            ))
            .unwrap();
    }
    for id in [3, 2, 0, 5, 4, 1, 0, 3, 2, 4, 5] {
        ms.main_table_mut()
            .add_row(row_from_defs(
                schema::main_table::REQUIRED_COLUMNS,
                &[("DATA_DESC_ID", i(id))],
            ))
            .unwrap();
    }

    let request = MsSelection {
        correlation: Some("2:YY,XX".into()),
        ..MsSelection::default()
    };
    let mut indices = MsSelectionIndices::default();
    let parsed = ms.parse_ms_tool_selection(&request, &mut indices).unwrap();
    assert_eq!(indices.poldd, [3, 0]);
    assert_eq!(parsed.select_rows(&ms).unwrap(), [0, 2, 6, 7]);
    let projections = parsed.into_correlations();
    assert_eq!(projections.len(), 2);
    for (plan, (id, positions)) in projections.iter().zip([(3, [1, 0]), (0, [0, 3])]) {
        assert_eq!(plan.description_id, id);
        assert_eq!(plan.indices, positions);
        assert_eq!(
            plan.types.iter().map(|t| t.code()).collect::<Vec<_>>(),
            [12, 9]
        );
    }
}

#[test]
fn tool_polarization_and_explicit_descriptions_both_restrict_rows() {
    let root = tempfile::tempdir().unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/mssel_test_small_multifield_spw.ms.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(fixture).unwrap(),
    ))
    .unpack(root.path())
    .unwrap();
    let ms = MeasurementSet::open(root.path().join("mssel_test_small_multifield_spw.ms")).unwrap();
    let mut indices = MsSelectionIndices::default();
    let request = MsSelection {
        correlation: Some("YY".into()),
        ..MsSelection::default()
    };
    let all = ms
        .parse_ms_tool_selection(&request, &mut indices)
        .unwrap()
        .select_rows(&ms)
        .unwrap();
    assert!(!all.is_empty());
    assert!(indices.poldd.len() > 1);
    let poldd = indices.poldd.clone();
    let first = MsSelection::new().data_description(&[poldd[0]]);
    let expected = apply_for_test(&first, &ms);
    assert!(!expected.is_empty() && expected.len() < all.len());
    let selected = ms
        .parse_ms_tool_selection(&request.clone().data_description(&[poldd[0]]), &mut indices)
        .unwrap();
    assert_eq!(selected.select_rows(&ms).unwrap(), expected);
    let none = ms
        .parse_ms_tool_selection(&request.data_description(&[i32::MAX]), &mut indices)
        .unwrap();
    assert!(none.select_rows(&ms).unwrap().is_empty());
    let unrestricted = ms
        .parse_ms_tool_selection(&MsSelection::new(), &mut indices)
        .unwrap();
    assert!(!unrestricted.has_row_expression());
    assert_eq!(indices.poldd, poldd);
}

#[test]
fn cached_flagdata_selection_matches_uncached_across_selectors_and_taql() {
    let root = tempfile::tempdir().unwrap();
    let fixture = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("tests/fixtures/mssel_test_small_multifield_spw.ms.tgz");
    tar::Archive::new(flate2::read::GzDecoder::new(
        std::fs::File::open(fixture).unwrap(),
    ))
    .unpack(root.path())
    .unwrap();
    let ms = MeasurementSet::open(root.path().join("mssel_test_small_multifield_spw.ms")).unwrap();
    let mut cache = MsRowSelectionCache::new(ms.row_count());
    let requests = [
        MsSelection::default(),
        MsSelection {
            selectdata: true,
            field: Some("0".into()),
            ..MsSelection::default()
        },
        MsSelection {
            selectdata: true,
            spw: Some("0:0~2".into()),
            ..MsSelection::default()
        },
        MsSelection {
            selectdata: true,
            antenna: Some("0&1".into()),
            ..MsSelection::default()
        },
        MsSelection {
            selectdata: true,
            scan: Some("1".into()),
            ..MsSelection::default()
        },
        MsSelection::new().taql("ANTENNA1 != ANTENNA2"),
    ];
    for request in &requests {
        let expected =
            resolve_flagdata_selection_with_system_budget(&ms, request, Some(0)).unwrap();
        let (rows, channels) =
            resolve_flagdata_row_indices_cached(&ms, request, Some(0), Some(&mut cache)).unwrap();
        let exp_rows: Vec<usize> = expected.row_indices().collect();
        assert_eq!(rows, exp_rows, "row mismatch for {request:?}");
        assert_eq!(
            channels, expected.channel_selections,
            "channel mismatch for {request:?}"
        );
    }
    assert!(
        cache.cached_column_count() >= 3,
        "expected CASA selectors to populate MsRowSelectionCache, got {}",
        cache.cached_column_count()
    );
    // Also exercise time_bounds() on TimeSelection and unsorted-time block skipping via a synthetic MS.
    let times = ms
        .main_table()
        .column_accessor("TIME")
        .unwrap()
        .scalar_cells_owned()
        .unwrap();
    if let Some(Some(casa_core::ScalarValue::Float64(t0))) = times.first() {
        let time_req = MsSelection {
            selectdata: true,
            timerange: Some(format!("{}~{}", t0 - 1.0, t0 + 1.0)),
            ..MsSelection::default()
        };
        if let Ok(expected) = resolve_flagdata_selection_with_system_budget(&ms, &time_req, Some(0))
        {
            let (rows, _) =
                resolve_flagdata_row_indices_cached(&ms, &time_req, Some(0), Some(&mut cache))
                    .unwrap();
            assert_eq!(rows, expected.row_indices().collect::<Vec<_>>());
        }
    }
}
