// SPDX-License-Identifier: LGPL-3.0-or-later
//! Admit new columns without changing storage managers outside the binding.

use std::collections::{BTreeSet, HashSet};
use std::path::Path;

use casa_aipsio::ByteOrder;
use casa_core::{RecordField, RecordValue, ScalarValue, Value};

use crate::DataManagerInfo;
use crate::table::{ColumnAddition, ManagerAddition};

use super::row_changes::StagedEdit;
use super::table_control::{
    ColumnDescContents, DataManagerEntry, PlainColumnEntry, TableDatContents,
};
use super::{
    CompositeStorage, StorageError, incremental_stman, standard_stman, stman_aipsio, tiled_stman,
};

pub(crate) enum ColumnGroupPayload<'a> {
    Defaults,
    Scalars([&'a [Option<ScalarValue>]; 2]),
    Tiled(&'a crate::streamed_tiled::StreamedTiledShapeColumn),
    CompressedEngine,
}

impl<'a> StagedEdit<'a> {
    pub(crate) fn stage_columns(
        table: &'a Path,
        dat: TableDatContents,
        added: Vec<ColumnAddition>,
        dminfo: Option<ManagerAddition>,
        existing: &[DataManagerInfo],
    ) -> Result<Self, StorageError> {
        Self::stage_column_groups(
            table,
            dat,
            [(added, dminfo, ColumnGroupPayload::Defaults)],
            existing,
        )
    }

    pub(crate) fn stage_column_groups(
        table: &'a Path,
        mut dat: TableDatContents,
        groups: impl IntoIterator<
            Item = (
                Vec<ColumnAddition>,
                Option<ManagerAddition>,
                ColumnGroupPayload<'a>,
            ),
        >,
        existing: &[DataManagerInfo],
    ) -> Result<Self, StorageError> {
        if dat.table_desc.columns.len() != dat.column_set.columns.len() {
            return Err(StorageError::FormatMismatch(
                "table descriptor and column set lengths disagree".into(),
            ));
        }
        let edit = Self::new(table)?;
        let mut staged_seqs = HashSet::new();
        for (columns, manager, payload) in groups {
            edit.stage_column_group(
                &mut dat,
                columns,
                manager,
                existing,
                payload,
                &mut staged_seqs,
            )?;
        }
        edit.stage_control(&dat)?;
        Ok(edit)
    }

    fn stage_column_group(
        &self,
        dat: &mut TableDatContents,
        added: Vec<ColumnAddition>,
        dminfo: Option<ManagerAddition>,
        existing: &[DataManagerInfo],
        payload: ColumnGroupPayload<'_>,
        staged_seqs: &mut HashSet<u32>,
    ) -> Result<(), StorageError> {
        if added.is_empty() {
            return Ok(());
        }
        let mut groups = BTreeSet::new();
        let mut defaults = RecordValue::default();
        let mut names: HashSet<_> = dat
            .table_desc
            .columns
            .iter()
            .map(|c| c.col_name.clone())
            .collect();
        let mut manager_names: HashSet<_> = dat
            .table_desc
            .columns
            .iter()
            .map(|column| column.data_manager_group.clone())
            .collect();
        manager_names.extend(existing.iter().map(|dm| dm.name.clone()));
        let spec = dminfo.as_ref().map(|dm| &dm.spec);
        let mut assigned = if let Some(dm) = &dminfo {
            if !dm.name.is_empty() && !manager_names.insert(dm.name.clone()) {
                return Err(StorageError::Schema(format!(
                    "storage manager {} already exists",
                    dm.name
                )));
            }
            Some((allocate(dat, &dm.kind)?, dm.kind.clone(), dm.name.clone()))
        } else {
            existing
                .iter()
                .find(|dm| admits_add(&dm.dm_type))
                .map(|dm| (dm.seq_nr, dm.dm_type.clone(), dm.name.clone()))
        };
        for column in added {
            let mut desc = ColumnDescContents::from_column_schema(&column.schema);
            if !names.insert(desc.col_name.clone()) {
                return Err(StorageError::Schema(format!(
                    "column {} already exists",
                    desc.col_name
                )));
            }
            let (seq, kind, group) = match &assigned {
                Some(binding) => binding.clone(),
                None => {
                    let kind = column
                        .manager_type
                        .unwrap_or_else(|| "StandardStMan".to_string());
                    let requested = column.manager_group.unwrap_or_else(|| kind.clone());
                    let mut name = requested.clone();
                    let mut suffix = 1u64;
                    while !manager_names.insert(name.clone()) {
                        name = format!("{requested}_{suffix}");
                        suffix = suffix.checked_add(1).ok_or_else(|| {
                            StorageError::Schema(
                                "storage manager group name space exhausted".into(),
                            )
                        })?;
                    }
                    let chosen = (allocate(dat, &kind)?, kind, name);
                    if admits_add(&chosen.1) {
                        assigned = Some(chosen.clone());
                    }
                    chosen
                }
            };
            // A manager's stored name can be empty even when its column
            // descriptions name a group (for example StManAipsIO).
            // Joining a manager keeps that descriptor's declared binding.
            if let Some((declared, _)) = dat
                .table_desc
                .columns
                .iter()
                .zip(&dat.column_set.columns)
                .find(|(_, entry)| entry.dm_seq_nr == seq)
            {
                desc.data_manager_type = declared.data_manager_type.clone();
                desc.data_manager_group = declared.data_manager_group.clone();
            } else {
                desc.data_manager_type = kind;
                desc.data_manager_group = group;
            }
            desc.keywords = column.keywords;
            if let Some(value) = column.default {
                defaults.push(RecordField::new(&desc.col_name, value));
            }
            dat.column_set.columns.push(PlainColumnEntry {
                original_name: desc.col_name.clone(),
                dm_seq_nr: seq,
                is_array: desc.is_array,
            });
            dat.table_desc.columns.push(desc);
            groups.insert(seq);
        }
        for seq in groups {
            if !staged_seqs.insert(seq) {
                return Err(StorageError::Schema(format!(
                    "multiple column groups cannot target storage manager {seq}"
                )));
            }
            let columns: Vec<_> = dat
                .table_desc
                .columns
                .iter()
                .zip(&dat.column_set.columns)
                .filter(|(_, entry)| entry.dm_seq_nr == seq)
                .map(|(column, _)| column.clone())
                .collect();
            if columns.is_empty() {
                return Err(StorageError::FormatMismatch(format!(
                    "storage manager {seq} has no bound columns"
                )));
            }
            let original = existing.iter().find(|dm| dm.seq_nr == seq);
            let output = match &payload {
                ColumnGroupPayload::Defaults => {
                    self.write_added_columns(dat, seq, &columns, original, &defaults, spec)?
                }
                ColumnGroupPayload::Scalars(values) => {
                    if original.is_some()
                        || columns.len() != values.len()
                        || columns[0].data_manager_type != "StandardStMan"
                    {
                        return Err(StorageError::Schema(
                            "scalar column payload requires a new two-column StandardStMan".into(),
                        ));
                    }
                    if values.iter().any(|col| col.len() as u64 != dat.nrrow) {
                        return Err(StorageError::FormatMismatch(
                            "scalar column payload row count disagrees with table descriptor"
                                .into(),
                        ));
                    }
                    let path = self.staged.path().join(format!("table.f{seq}"));
                    Some(standard_stman::write_ssm_file_scalar_columns(
                        &path,
                        &columns,
                        values,
                        dat.big_endian,
                        &columns[0].data_manager_group,
                    )?)
                }
                ColumnGroupPayload::Tiled(stream) => {
                    let [column] = columns.as_slice() else {
                        return Err(StorageError::Schema("expected one streamed column".into()));
                    };
                    if original.is_some() || column.data_manager_type != "TiledShapeStMan" {
                        return Err(StorageError::Schema(
                            "streamed tiled payload requires a new TiledShapeStMan".into(),
                        ));
                    }
                    if stream.row_count() as u64 != dat.nrrow {
                        return Err(StorageError::FormatMismatch(
                            "streamed tiled payload row count disagrees with table descriptor"
                                .into(),
                        ));
                    }
                    if !stream.matches_descriptor(column) {
                        return Err(StorageError::Schema(
                            "streamed column type or rank differs from the schema".into(),
                        ));
                    }
                    crate::streamed_tiled::install_streamed_tiled_shape_column(
                        self.staged.path(),
                        seq,
                        &column.data_manager_group,
                        (*stream).clone(),
                    )?;
                    None
                }
                ColumnGroupPayload::CompressedEngine => {
                    if original.is_some()
                        || columns
                            .iter()
                            .any(|c| !super::is_virtual_engine(&c.data_manager_type))
                    {
                        return Err(StorageError::Schema(
                            "compressed engine payload requires a new virtual data manager".into(),
                        ));
                    }
                    // The validated logical array owns no physical file.
                    None
                }
            };
            if let Some(blob) = output {
                let manager = dat
                    .column_set
                    .data_managers
                    .iter_mut()
                    .find(|dm| dm.seq_nr == seq)
                    .ok_or_else(|| {
                        StorageError::FormatMismatch(format!(
                            "missing storage manager entry {seq} in table descriptor"
                        ))
                    })?;
                manager.data = blob;
            }
        }
        Ok(())
    }

    fn write_added_columns(
        &self,
        dat: &TableDatContents,
        seq: u32,
        columns: &[ColumnDescContents],
        existing: Option<&DataManagerInfo>,
        defaults: &RecordValue,
        spec: Option<&RecordValue>,
    ) -> Result<Option<Vec<u8>>, StorageError> {
        let name = existing.map_or(&columns[0].data_manager_group, |dm| &dm.name);
        let kind = existing.map_or(&columns[0].data_manager_type, |dm| &dm.dm_type);
        let file = format!("table.f{seq}");
        let dst = self.staged.path().join(&file);
        let nrows = usize::try_from(dat.nrrow).map_err(|_| {
            StorageError::FormatMismatch("column addition row count overflow".into())
        })?;
        let defaults = RecordValue::new(
            defaults
                .fields()
                .iter()
                .filter(|field| columns.iter().any(|column| column.col_name == field.name))
                .cloned()
                .collect(),
        );
        let mut rows = if let Some(existing) = existing {
            let names: Vec<&str> = existing.columns.iter().map(String::as_str).collect();
            let loaded = CompositeStorage
                .load_selected_columns_with_row_hint(self.table, &names, Some(dat.nrrow))?
                .rows;
            if loaded.len() != nrows {
                return Err(StorageError::FormatMismatch(format!(
                    "existing storage manager {seq} returned {} rows, expected {nrows}",
                    loaded.len()
                )));
            }
            loaded
        } else {
            let mut rows = Vec::new();
            rows.try_reserve_exact(nrows).map_err(|_| {
                StorageError::FormatMismatch(format!(
                    "column addition row buffer for {nrows} rows exceeds memory"
                ))
            })?;
            rows.resize_with(nrows, RecordValue::default);
            rows
        };
        for row in &mut rows {
            for field in defaults.fields() {
                row.push(field.clone());
            }
        }
        match kind.as_str() {
            "StandardStMan" if existing.is_some() => Ok(Some(standard_stman::rewrite_ssm_rows(
                &self.table.join(file),
                &dst,
                columns,
                &rows,
                name,
            )?)),
            "StandardStMan" => {
                let layout = Some((
                    uint_spec(spec, "BUCKETSIZE").filter(|&n| n >= 128),
                    uint_spec(spec, "PERSCACHESIZE").unwrap_or(2),
                ));
                Ok(Some(standard_stman::write_ssm_with_bucket(
                    &dst,
                    columns,
                    &rows,
                    dat.big_endian,
                    name,
                    layout,
                )?))
            }
            "StManAipsIO" => {
                stman_aipsio::write_named_stman_file(
                    &dst,
                    seq,
                    columns,
                    &rows,
                    ByteOrder::BigEndian,
                    name,
                )?;
                Ok(None)
            }
            "IncrementalStMan" => {
                incremental_stman::write_ism_with_layout(
                    &dst,
                    columns,
                    &rows,
                    dat.big_endian,
                    uint_spec(spec, "BUCKETSIZE").filter(|&n| n > 0),
                    uint_spec(spec, "PERSCACHESIZE").unwrap_or(1),
                )?;
                Ok(Some(incremental_stman::serialize_ism_dm_blob(name)?))
            }
            "TiledShapeStMan" | "TiledColumnStMan" | "TiledCellStMan" => {
                let shape = tile_shape(spec)?;
                if columns.iter().any(|col| !col.is_array || col.is_record()) {
                    return Err(StorageError::Schema(format!(
                        "{kind} requires array columns"
                    )));
                }
                tiled_stman::save_tiled_columns(
                    self.staged.path(),
                    seq,
                    kind,
                    columns,
                    &rows,
                    dat.big_endian,
                    shape.as_deref(),
                    name,
                    &dat.table_desc.private_keywords,
                )?;
                if let Some(cache) = u64_spec(spec, "MAXIMUMCACHESIZE") {
                    tiled_stman::append::set_cache(&dst, cache)?;
                }
                Ok(None)
            }
            other => Err(StorageError::UnsupportedDataManager(other.to_string())),
        }
    }
}

fn allocate(dat: &mut TableDatContents, kind: &str) -> Result<u32, StorageError> {
    let mut seq = dat.column_set.seq_count;
    for dm in &dat.column_set.data_managers {
        let after = dm.seq_nr.checked_add(1).ok_or_else(|| {
            StorageError::FormatMismatch("storage manager sequence number overflow".into())
        })?;
        seq = seq.max(after);
    }
    let next_count = seq.checked_add(1).ok_or_else(|| {
        StorageError::FormatMismatch("storage manager sequence number overflow".into())
    })?;
    dat.column_set.seq_count = next_count;
    dat.column_set.data_managers.push(DataManagerEntry {
        type_name: kind.to_string(),
        seq_nr: seq,
        data: Vec::new(),
    });
    Ok(seq)
}

fn admits_add(kind: &str) -> bool {
    matches!(kind, "StandardStMan" | "StManAipsIO")
}

fn uint_spec(spec: Option<&RecordValue>, key: &str) -> Option<u32> {
    u64_spec(spec, key).and_then(|v| u32::try_from(v).ok())
}

fn u64_spec(spec: Option<&RecordValue>, key: &str) -> Option<u64> {
    match spec?.get(key)? {
        Value::Scalar(ScalarValue::Int32(x)) => u64::try_from(*x).ok(),
        Value::Scalar(ScalarValue::Int64(x)) => u64::try_from(*x).ok(),
        Value::Scalar(ScalarValue::UInt32(x)) => Some(u64::from(*x)),
        _ => None,
    }
}

fn tile_shape(spec: Option<&RecordValue>) -> Result<Option<Vec<usize>>, StorageError> {
    let Some(value) = spec.and_then(|spec| spec.get("DEFAULTTILESHAPE")) else {
        return Ok(None);
    };
    let invalid = || StorageError::Schema("DEFAULTTILESHAPE must contain positive integers".into());
    let dims: Vec<i64> = match value {
        Value::Array(casa_core::ArrayValue::Int32(a)) if a.ndim() == 1 => {
            a.iter().copied().map(i64::from).collect()
        }
        Value::Array(casa_core::ArrayValue::Int64(a)) if a.ndim() == 1 => {
            a.iter().copied().collect()
        }
        Value::Array(casa_core::ArrayValue::UInt32(a)) if a.ndim() == 1 => {
            a.iter().copied().map(i64::from).collect()
        }
        _ => return Err(invalid()),
    };
    if dims.is_empty() {
        return Err(invalid());
    }
    dims.iter()
        .map(|&n| {
            i32::try_from(n)
                .ok()
                .filter(|&size| size > 0)
                .and_then(|size| usize::try_from(size).ok())
                .ok_or_else(invalid)
        })
        .collect::<Result<Vec<_>, _>>()
        .map(Some)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::storage::table_control::{TableDatResult, read_table_dat_dispatch};
    use crate::{ColumnSchema, DataManagerKind, Table, TableOptions, TableSchema};
    use casa_core::PrimitiveType;
    use ndarray::{ArrayD, IxDyn};

    fn make_base_table(dir: &Path) -> (TableDatContents, Vec<DataManagerInfo>) {
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)]).unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "ID",
                Value::Scalar(ScalarValue::Int32(1)),
            )]))
            .unwrap();
        table
            .save(TableOptions::new(dir).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let TableDatResult::Plain(dat) =
            read_table_dat_dispatch(&dir.join(super::super::TABLE_CONTROL_FILE)).unwrap()
        else {
            panic!("expected plain table");
        };
        let dms = CompositeStorage::extract_dm_info(dir, &dat);
        (dat, dms)
    }

    #[test]
    fn allocate_guards_overflow_and_lagging_seq_count() {
        let dir = tempfile::tempdir().unwrap();
        let (mut dat, _) = make_base_table(dir.path());
        dat.column_set.seq_count = 0;
        let seq = allocate(&mut dat, "StandardStMan").unwrap();
        assert_eq!(seq, 1);
        assert_eq!(dat.column_set.seq_count, 2);

        dat.column_set.seq_count = u32::MAX;
        assert!(matches!(
            allocate(&mut dat, "StandardStMan"),
            Err(StorageError::FormatMismatch(_))
        ));
    }

    #[test]
    fn empty_added_group_does_not_allocate_orphan_manager() {
        let dir = tempfile::tempdir().unwrap();
        let (mut dat, dms) = make_base_table(dir.path());
        let initial_dms = dat.column_set.data_managers.len();
        let edit = StagedEdit::new(dir.path()).unwrap();
        let mut staged = HashSet::new();
        edit.stage_column_group(
            &mut dat,
            Vec::new(),
            Some(ManagerAddition {
                kind: "StandardStMan".into(),
                name: "ORPHAN".into(),
                spec: RecordValue::default(),
            }),
            &dms,
            ColumnGroupPayload::Defaults,
            &mut staged,
        )
        .unwrap();
        assert_eq!(dat.column_set.data_managers.len(), initial_dms);
    }

    #[test]
    fn stage_column_groups_rejects_conflicting_groups_and_bad_scalar_payload() {
        let dir = tempfile::tempdir().unwrap();
        let (dat, dms) = make_base_table(dir.path());
        let col = |name: &str| ColumnAddition {
            schema: ColumnSchema::scalar(name, PrimitiveType::Int32),
            default: Some(Value::Scalar(ScalarValue::Int32(7))),
            keywords: RecordValue::default(),
            manager_type: None,
            manager_group: None,
        };
        let err = StagedEdit::stage_column_groups(
            dir.path(),
            dat.clone(),
            [
                (vec![col("A")], None, ColumnGroupPayload::Defaults),
                (vec![col("B")], None, ColumnGroupPayload::Defaults),
            ],
            &dms,
        );
        assert!(matches!(err, Err(StorageError::Schema(_))));

        // Wrong row count for Scalars payload (2 rows for a 1-row table).
        let vals = [
            Some(ScalarValue::Float32(1.0)),
            Some(ScalarValue::Float32(2.0)),
        ];
        let err = StagedEdit::stage_column_groups(
            dir.path(),
            dat,
            [(
                vec![
                    ColumnAddition {
                        schema: ColumnSchema::scalar("S1", PrimitiveType::Float32),
                        default: None,
                        keywords: RecordValue::default(),
                        manager_type: None,
                        manager_group: None,
                    },
                    ColumnAddition {
                        schema: ColumnSchema::scalar("S2", PrimitiveType::Float32),
                        default: None,
                        keywords: RecordValue::default(),
                        manager_type: None,
                        manager_group: None,
                    },
                ],
                Some(ManagerAddition {
                    kind: "StandardStMan".into(),
                    name: "NEW_SSM".into(),
                    spec: RecordValue::default(),
                }),
                ColumnGroupPayload::Scalars([&vals, &vals]),
            )],
            &dms,
        );
        assert!(matches!(err, Err(StorageError::FormatMismatch(_))));
    }

    #[test]
    fn tile_shape_and_u64_spec_validate_bounds_and_rank() {
        let mut spec = RecordValue::default();
        spec.upsert(
            "DEFAULTTILESHAPE",
            Value::Array(casa_core::ArrayValue::Int32(ArrayD::zeros(IxDyn(&[0])))),
        );
        assert!(matches!(
            tile_shape(Some(&spec)),
            Err(StorageError::Schema(_))
        ));

        spec.upsert(
            "DEFAULTTILESHAPE",
            Value::Array(casa_core::ArrayValue::Int32(ArrayD::from_elem(
                IxDyn(&[2, 2]),
                4,
            ))),
        );
        assert!(matches!(
            tile_shape(Some(&spec)),
            Err(StorageError::Schema(_))
        ));

        spec.upsert(
            "DEFAULTTILESHAPE",
            Value::Array(casa_core::ArrayValue::Int64(
                ArrayD::from_shape_vec(IxDyn(&[1]), vec![i64::from(i32::MAX) + 1]).unwrap(),
            )),
        );
        assert!(matches!(
            tile_shape(Some(&spec)),
            Err(StorageError::Schema(_))
        ));

        spec.upsert(
            "DEFAULTTILESHAPE",
            Value::Array(casa_core::ArrayValue::UInt32(
                ArrayD::from_shape_vec(IxDyn(&[2]), vec![4, 8]).unwrap(),
            )),
        );
        assert_eq!(tile_shape(Some(&spec)).unwrap(), Some(vec![4, 8]));

        let big_cache = (u64::from(u32::MAX) + 1024) as i64;
        spec.upsert(
            "MAXIMUMCACHESIZE",
            Value::Scalar(ScalarValue::Int64(big_cache)),
        );
        assert_eq!(
            u64_spec(Some(&spec), "MAXIMUMCACHESIZE"),
            Some(big_cache as u64)
        );
    }
}
