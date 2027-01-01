// SPDX-License-Identifier: LGPL-3.0-or-later
//! Table description hypercolumn definitions (`Hypercolumn_<name>` private keywords).

use std::collections::HashSet;

use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};

use super::table_control::ColumnDescContents;
use crate::DataManagerKind;

/// Private keyword prefix for casacore hypercolumn definitions (`theHyperPrefix`).
pub(crate) const HYPERCOLUMN_PREFIX: &str = "Hypercolumn_";

/// One tiled storage manager group being written during `Table::save*`.
pub(crate) struct TiledGroupSpec<'a> {
    pub(crate) kind: DataManagerKind,
    pub(crate) name: &'a str,
    pub(crate) columns: &'a [&'a ColumnDescContents],
}

/// Returns whether any hypercolumn definition in `private_keywords` lists `name`
/// as a coordinate or id column.
pub(crate) fn is_id_or_coordinate_column(private_keywords: &RecordValue, name: &str) -> bool {
    private_keywords
        .fields()
        .iter()
        .filter(|field| field.name.starts_with(HYPERCOLUMN_PREFIX))
        .filter_map(|field| match &field.value {
            Value::Record(definition) => Some(definition),
            _ => None,
        })
        .flat_map(|definition| ["coord", "id"].map(|list| definition.get(list)))
        .any(|list| match list {
            Some(Value::Array(ArrayValue::String(names))) => names.iter().any(|n| n == name),
            _ => false,
        })
}

/// Renames `old` to `new` across all hypercolumn definitions in `private_keywords`.
pub(crate) fn rename_in_hypercolumns(private_keywords: &mut RecordValue, old: &str, new: &str) {
    if old.is_empty() || old == new {
        return;
    }
    for field in private_keywords.fields_mut() {
        if !field.name.starts_with(HYPERCOLUMN_PREFIX) {
            continue;
        }
        let Value::Record(definition) = &mut field.value else {
            continue;
        };
        for list in definition.fields_mut() {
            if !matches!(list.name.as_str(), "data" | "coord" | "id") {
                continue;
            }
            let Value::Array(ArrayValue::String(array)) = &mut list.value else {
                continue;
            };
            for entry in array.iter_mut() {
                if entry == old {
                    *entry = new.to_string();
                }
            }
        }
    }
}

/// Removes `removed` columns from hypercolumn definitions in `private_keywords`.
///
/// Removed entries are dropped from `data` and `id`, replaced with `""` in
/// `coord` (preserving axis indices, and collapsing `coord` to empty if all
/// entries become `""`), and any hypercolumn whose `data` becomes empty is removed.
pub(crate) fn remove_from_hypercolumns(private_keywords: &mut RecordValue, removed: &[&str]) {
    retain_hypercolumn_columns(private_keywords, |name| !removed.contains(&name));
}

/// Returns a copy of `private_keywords` whose hypercolumn definitions retain
/// only columns present in `columns`.
pub(crate) fn filter_hypercolumns_to_columns(
    private_keywords: &RecordValue,
    columns: &[ColumnDescContents],
) -> RecordValue {
    let present: HashSet<&str> = columns.iter().map(|col| col.col_name.as_str()).collect();
    let mut filtered = private_keywords.clone();
    retain_hypercolumn_columns(&mut filtered, |name| present.contains(name));
    filtered
}

fn retain_hypercolumn_columns(private_keywords: &mut RecordValue, keep: impl Fn(&str) -> bool) {
    for field in private_keywords.fields_mut() {
        if !field.name.starts_with(HYPERCOLUMN_PREFIX) {
            continue;
        }
        let Value::Record(definition) = &mut field.value else {
            continue;
        };
        for list in definition.fields_mut() {
            let Value::Array(ArrayValue::String(array)) = &mut list.value else {
                continue;
            };
            let mut names: Vec<String> = array.iter().cloned().collect();
            let original_len = names.len();
            let mut changed = false;
            match list.name.as_str() {
                "data" | "id" => {
                    names.retain(|name| keep(name));
                    changed = names.len() != original_len;
                }
                "coord" => {
                    for entry in &mut names {
                        if !entry.is_empty() && !keep(entry) {
                            entry.clear();
                            changed = true;
                        }
                    }
                    if changed && names.iter().all(String::is_empty) {
                        names.clear();
                    }
                }
                _ => continue,
            }
            if changed {
                *array = ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&[names.len()]), names)
                    .expect("a vector's shape is its length");
            }
        }
    }

    let emptied: Vec<_> = private_keywords
        .fields()
        .iter()
        .filter(|field| field.name.starts_with(HYPERCOLUMN_PREFIX))
        .filter(|field| match &field.value {
            Value::Record(definition) => matches!(
                definition.get("data"),
                Some(Value::Array(array)) if array.shape().contains(&0)
            ),
            _ => false,
        })
        .map(|field| field.name.clone())
        .collect();
    for name in emptied {
        private_keywords.remove(&name);
    }
}

/// Returns the first hypercolumn name in `private_keywords` compatible with a
/// tiled manager of `kind` storing `group_columns`.
pub(crate) fn matching_tiled_hypercolumn_name<'a>(
    private_keywords: &'a RecordValue,
    kind: DataManagerKind,
    group_columns: &[&ColumnDescContents],
) -> Option<&'a str> {
    private_keywords.fields().iter().find_map(|field| {
        let name = field.name.strip_prefix(HYPERCOLUMN_PREFIX)?;
        if name.is_empty() {
            return None;
        }
        let Value::Record(record) = &field.value else {
            return None;
        };
        is_compatible_with_tiled_group(record, kind, group_columns).then_some(name)
    })
}

/// Filters `private_keywords` for saving `table_columns` and drops any
/// `Hypercolumn_<group.name>` whose definition is incompatible with its tiled group.
pub(crate) fn private_keywords_for_save(
    private_keywords: &RecordValue,
    table_columns: &[ColumnDescContents],
    tiled_groups: &[TiledGroupSpec<'_>],
) -> RecordValue {
    let mut result = filter_hypercolumns_to_columns(private_keywords, table_columns);
    for group in tiled_groups {
        let key = format!("{HYPERCOLUMN_PREFIX}{}", group.name);
        let compatible = match result.get(&key) {
            Some(Value::Record(record)) => {
                is_compatible_with_tiled_group(record, group.kind, group.columns)
            }
            Some(_) => false,
            None => continue,
        };
        if !compatible {
            result.remove(&key);
        }
    }
    result
}

fn is_compatible_with_tiled_group(
    record: &RecordValue,
    kind: DataManagerKind,
    group_columns: &[&ColumnDescContents],
) -> bool {
    if !matches!(
        kind,
        DataManagerKind::TiledColumnStMan
            | DataManagerKind::TiledShapeStMan
            | DataManagerKind::TiledCellStMan
    ) || group_columns.is_empty()
        || !group_columns.iter().all(|col| col.is_array)
    {
        return false;
    }

    let ndim = match record.get("ndim") {
        Some(Value::Scalar(ScalarValue::UInt32(n))) if *n > 0 => *n as usize,
        Some(Value::Scalar(ScalarValue::Int32(n))) if *n > 0 => *n as usize,
        _ => return false,
    };

    let coord_ok = match record.get("coord") {
        None => true,
        Some(Value::Array(ArrayValue::String(names))) => {
            names.ndim() == 1 && names.len() <= ndim && names.iter().all(String::is_empty)
        }
        Some(_) => false,
    };
    let id_ok = match record.get("id") {
        None => true,
        Some(Value::Array(ArrayValue::String(names))) => names.ndim() == 1 && names.is_empty(),
        Some(_) => false,
    };
    if !coord_ok || !id_ok {
        return false;
    }

    let Some(Value::Array(ArrayValue::String(data_names))) = record.get("data") else {
        return false;
    };
    if data_names.ndim() != 1 || data_names.len() != group_columns.len() {
        return false;
    }
    let mut def_set = HashSet::with_capacity(data_names.len());
    for name in data_names {
        if name.is_empty() || !def_set.insert(name.as_str()) {
            return false;
        }
    }
    let group_set: HashSet<&str> = group_columns
        .iter()
        .map(|col| col.col_name.as_str())
        .collect();
    if def_set != group_set {
        return false;
    }

    let expected_rank = match kind {
        DataManagerKind::TiledCellStMan => ndim,
        DataManagerKind::TiledColumnStMan | DataManagerKind::TiledShapeStMan => {
            if ndim < 2 {
                return false;
            }
            ndim - 1
        }
        _ => return false,
    };
    group_columns.iter().all(|col| {
        let shape_ok = col.shape.is_empty() || col.shape.len() == expected_rank;
        shape_ok && (col.nrdim <= 0 || col.nrdim as usize == expected_rank)
    })
}

#[cfg(test)]
mod tests {
    use casa_core::RecordField;

    use super::*;
    use crate::storage::data_type::CasacoreDataType;

    fn col_desc(name: &str, nrdim: i32, is_array: bool) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.to_string(),
            comment: String::new(),
            data_manager_type: "TiledShapeStMan".to_string(),
            data_manager_group: "TiledMixed".to_string(),
            data_type: CasacoreDataType::TpFloat,
            option: 0,
            nrdim,
            shape: Vec::new(),
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array,
            primitive_type: None,
        }
    }

    fn string_array(names: &[&str]) -> Value {
        let vec: Vec<String> = names.iter().map(|s| (*s).to_string()).collect();
        Value::Array(ArrayValue::from_string_vec(vec))
    }

    fn hypercolumn_record(
        ndim: u32,
        data: &[&str],
        coord: Option<&[&str]>,
        id: Option<&[&str]>,
    ) -> Value {
        let mut fields = vec![
            RecordField::new("ndim", Value::Scalar(ScalarValue::UInt32(ndim))),
            RecordField::new("data", string_array(data)),
        ];
        if let Some(coord) = coord {
            fields.push(RecordField::new("coord", string_array(coord)));
        }
        if let Some(id) = id {
            fields.push(RecordField::new("id", string_array(id)));
        }
        Value::Record(RecordValue::new(fields))
    }

    #[test]
    fn rename_and_id_coord_check_update_hypercolumns() {
        let mut keywords = RecordValue::new(vec![RecordField::new(
            "Hypercolumn_HC",
            hypercolumn_record(
                3,
                &["data", "weight"],
                Some(&["pol", "freq"]),
                Some(&["id"]),
            ),
        )]);
        assert!(is_id_or_coordinate_column(&keywords, "pol"));
        assert!(is_id_or_coordinate_column(&keywords, "id"));
        assert!(!is_id_or_coordinate_column(&keywords, "data"));

        rename_in_hypercolumns(&mut keywords, "weight", "wt");
        let Value::Record(hc) = keywords.get("Hypercolumn_HC").unwrap() else {
            panic!("expected hypercolumn record");
        };
        assert_eq!(hc.get("data"), Some(&string_array(&["data", "wt"])));
    }

    #[test]
    fn remove_from_hypercolumns_preserves_coord_slots_and_drops_emptied() {
        let mut keywords = RecordValue::new(vec![
            RecordField::new(
                "Hypercolumn_PartialCoord",
                hypercolumn_record(3, &["data", "weight"], Some(&["pol", "freq", "time"]), None),
            ),
            RecordField::new(
                "Hypercolumn_Collapse",
                hypercolumn_record(3, &["data"], Some(&["pol", ""]), Some(&["id"])),
            ),
            RecordField::new(
                "Hypercolumn_EmptyData",
                hypercolumn_record(3, &["only"], None, None),
            ),
        ]);

        remove_from_hypercolumns(&mut keywords, &["weight", "pol", "id", "only"]);

        let Value::Record(hc1) = keywords.get("Hypercolumn_PartialCoord").unwrap() else {
            panic!("expected Hypercolumn_PartialCoord");
        };
        assert_eq!(hc1.get("data"), Some(&string_array(&["data"])));
        assert_eq!(hc1.get("coord"), Some(&string_array(&["", "freq", "time"])));

        let Value::Record(hc2) = keywords.get("Hypercolumn_Collapse").unwrap() else {
            panic!("expected Hypercolumn_Collapse");
        };
        assert_eq!(hc2.get("coord"), Some(&string_array(&[])));
        assert_eq!(hc2.get("id"), Some(&string_array(&[])));

        assert!(keywords.get("Hypercolumn_EmptyData").is_none());
    }

    #[test]
    fn matching_tiled_hypercolumn_name_checks_variant_ndim_and_columns() {
        let keywords = RecordValue::new(vec![
            RecordField::new(
                "Hypercolumn_WithCoord",
                hypercolumn_record(3, &["data"], Some(&["", "freq"]), None),
            ),
            RecordField::new(
                "Hypercolumn_WrongRank",
                hypercolumn_record(2, &["data", "sigma"], None, None),
            ),
            RecordField::new(
                "Hypercolumn_TiledMixed",
                hypercolumn_record(3, &["sigma", "data"], Some(&["", ""]), Some(&[])),
            ),
        ]);

        let c_data = col_desc("data", 2, true);
        let c_sigma = col_desc("sigma", 2, true);
        let cols_pair = [&c_data, &c_sigma];
        assert_eq!(
            matching_tiled_hypercolumn_name(
                &keywords,
                DataManagerKind::TiledShapeStMan,
                &cols_pair
            ),
            Some("TiledMixed")
        );
        assert_eq!(
            matching_tiled_hypercolumn_name(
                &keywords,
                DataManagerKind::TiledColumnStMan,
                &cols_pair
            ),
            Some("TiledMixed")
        );
        assert_eq!(
            matching_tiled_hypercolumn_name(&keywords, DataManagerKind::TiledCellStMan, &cols_pair),
            Some("WrongRank")
        );
        assert_eq!(
            matching_tiled_hypercolumn_name(&keywords, DataManagerKind::TiledDataStMan, &cols_pair),
            None
        );

        let cols_single = [&c_data];
        assert_eq!(
            matching_tiled_hypercolumn_name(
                &keywords,
                DataManagerKind::TiledShapeStMan,
                &cols_single
            ),
            None
        );
    }

    #[test]
    fn private_keywords_for_save_filters_dropped_and_incompatible_colliding_groups() {
        let c_data = col_desc("data", 2, true);
        let c_sigma = col_desc("sigma", 2, true);
        let table_cols = vec![c_data.clone(), c_sigma.clone()];

        let keywords = RecordValue::new(vec![
            RecordField::new("KeepOtherPrivate", Value::Scalar(ScalarValue::Int32(7))),
            RecordField::new(
                "Hypercolumn_TiledMixed",
                hypercolumn_record(3, &["sigma", "dropped", "data"], None, None),
            ),
            RecordField::new(
                "Hypercolumn_DroppedOnly",
                hypercolumn_record(3, &["dropped"], None, None),
            ),
            RecordField::new(
                "Hypercolumn_HasCoord",
                hypercolumn_record(3, &["sigma", "data"], Some(&["freq"]), None),
            ),
        ]);

        // Non-tiled save keeps compatible hypercolumn (with dropped column stripped) and extra keywords.
        let ssm_saved = private_keywords_for_save(&keywords, &table_cols, &[]);
        assert_eq!(
            ssm_saved.get("KeepOtherPrivate"),
            Some(&Value::Scalar(ScalarValue::Int32(7)))
        );
        assert!(ssm_saved.get("Hypercolumn_DroppedOnly").is_none());
        let Value::Record(hc_mixed) = ssm_saved.get("Hypercolumn_TiledMixed").unwrap() else {
            panic!("expected TiledMixed after SSM save");
        };
        assert_eq!(
            hc_mixed.get("data"),
            Some(&string_array(&["sigma", "data"]))
        );
        let Value::Record(hc_coord) = ssm_saved.get("Hypercolumn_HasCoord").unwrap() else {
            panic!("expected HasCoord after SSM save");
        };
        assert_eq!(hc_coord.get("coord"), Some(&string_array(&[])));

        // Saving under TiledShapeStMan with matching name keeps Hypercolumn_TiledMixed.
        let group_cols = [&c_data, &c_sigma];
        let shape_saved = private_keywords_for_save(
            &keywords,
            &table_cols,
            &[TiledGroupSpec {
                kind: DataManagerKind::TiledShapeStMan,
                name: "TiledMixed",
                columns: &group_cols,
            }],
        );
        assert!(shape_saved.get("Hypercolumn_TiledMixed").is_some());

        // Saving under TiledCellStMan with same colliding name drops ndim=3 Hypercolumn_TiledMixed.
        let cell_saved = private_keywords_for_save(
            &keywords,
            &table_cols,
            &[TiledGroupSpec {
                kind: DataManagerKind::TiledCellStMan,
                name: "TiledMixed",
                columns: &group_cols,
            }],
        );
        assert!(cell_saved.get("Hypercolumn_TiledMixed").is_none());
        assert_eq!(
            cell_saved.get("KeepOtherPrivate"),
            Some(&Value::Scalar(ScalarValue::Int32(7)))
        );
    }

    #[test]
    fn rename_ignores_empty_placeholder_and_compatibility_enforces_axes_and_name() {
        let mut keywords = RecordValue::new(vec![RecordField::new(
            "Hypercolumn_HC",
            hypercolumn_record(3, &["data"], Some(&["", "freq"]), None),
        )]);
        rename_in_hypercolumns(&mut keywords, "", "BROKEN");
        let Value::Record(hc) = keywords.get("Hypercolumn_HC").unwrap() else {
            panic!("expected hypercolumn record");
        };
        assert_eq!(hc.get("coord"), Some(&string_array(&["", "freq"])));

        let c_data = col_desc("data", 2, true);
        let cols = [&c_data];
        let empty_name = RecordValue::new(vec![RecordField::new(
            "Hypercolumn_",
            hypercolumn_record(3, &["data"], None, None),
        )]);
        assert_eq!(
            matching_tiled_hypercolumn_name(&empty_name, DataManagerKind::TiledShapeStMan, &cols),
            None
        );

        let overlong_coord = RecordValue::new(vec![RecordField::new(
            "Hypercolumn_TooManyCoords",
            hypercolumn_record(3, &["data"], Some(&["", "", "", ""]), None),
        )]);
        assert_eq!(
            matching_tiled_hypercolumn_name(
                &overlong_coord,
                DataManagerKind::TiledShapeStMan,
                &cols
            ),
            None
        );

        let data_2d = ArrayValue::String(
            ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&[1, 1]), vec!["data".to_string()])
                .unwrap(),
        );
        let matrix_data = RecordValue::new(vec![RecordField::new(
            "Hypercolumn_Matrix",
            Value::Record(RecordValue::new(vec![
                RecordField::new("ndim", Value::Scalar(ScalarValue::UInt32(3))),
                RecordField::new("data", Value::Array(data_2d)),
            ])),
        )]);
        assert_eq!(
            matching_tiled_hypercolumn_name(&matrix_data, DataManagerKind::TiledShapeStMan, &cols),
            None
        );

        let mut unspecified_nrdim_3d = col_desc("data", -1, true);
        unspecified_nrdim_3d.shape = vec![2, 4, 8];
        let valid_3d_hc = RecordValue::new(vec![RecordField::new(
            "Hypercolumn_Rank2Cell",
            hypercolumn_record(3, &["data"], None, None),
        )]);
        assert_eq!(
            matching_tiled_hypercolumn_name(
                &valid_3d_hc,
                DataManagerKind::TiledShapeStMan,
                &[&unspecified_nrdim_3d]
            ),
            None
        );
    }
}
