// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn read_plain_table_dat_for_clone(
    source_path: &Path,
) -> Result<crate::storage::table_control::TableDatContents, TableError> {
    let control_path = source_path.join(crate::storage::TABLE_CONTROL_FILE);
    let table_dat = match crate::storage::table_control::read_table_dat_dispatch(&control_path)? {
        crate::storage::table_control::TableDatResult::Plain(table_dat) => table_dat,
        _ => {
            return Err(TableError::Storage(
                "cloning a tiled column in place only supports plain tables".to_string(),
            ));
        }
    };
    table_dat.require_separate_storage_for_write()?;
    Ok(table_dat)
}

pub(super) fn prepare_tiled_clone_metadata(
    table_dat: &crate::storage::table_control::TableDatContents,
    source_column: &str,
    target_column: &str,
    target_schema_column: &ColumnSchema,
    target_data_manager_name: &str,
    custom_keywords: Option<&RecordValue>,
    require_complex32: bool,
) -> Result<
    (
        crate::storage::table_control::DataManagerEntry,
        crate::storage::table_control::ColumnDescContents,
    ),
    TableError,
> {
    if table_dat
        .table_desc
        .columns
        .iter()
        .any(|desc| desc.col_name == target_column)
    {
        return Err(TableError::Storage(format!(
            "column \"{target_column}\" already exists on disk"
        )));
    }
    let source_desc = table_dat
        .table_desc
        .columns
        .iter()
        .find(|desc| desc.col_name == source_column)
        .ok_or_else(|| TableError::SchemaColumnUnknown {
            column: source_column.to_string(),
        })?;
    let source_plain_column = table_dat
        .column_set
        .columns
        .iter()
        .find(|entry| entry.original_name == source_column)
        .ok_or_else(|| {
            TableError::Storage(format!(
                "column \"{source_column}\" is not bound to an on-disk data manager"
            ))
        })?;
    let source_dm = table_dat
        .column_set
        .data_managers
        .iter()
        .find(|entry| entry.seq_nr == source_plain_column.dm_seq_nr)
        .cloned()
        .ok_or_else(|| {
            TableError::Storage(format!(
                "data manager {} for column \"{source_column}\" is missing",
                source_plain_column.dm_seq_nr
            ))
        })?;
    if !matches!(
        source_dm.type_name.as_str(),
        "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan"
    ) {
        return Err(TableError::Storage(format!(
            "column \"{source_column}\" is stored in {}, not a tiled data manager",
            source_dm.type_name
        )));
    }
    let source_group_columns = table_dat
        .column_set
        .columns
        .iter()
        .filter(|entry| entry.dm_seq_nr == source_plain_column.dm_seq_nr)
        .count();
    if source_group_columns != 1 {
        return Err(TableError::Storage(format!(
            "column \"{source_column}\" shares data manager {} with {source_group_columns} columns; clone currently supports single-column tiled managers",
            source_plain_column.dm_seq_nr
        )));
    }
    let mut target_desc =
        crate::storage::table_control::ColumnDescContents::from_column_schema(target_schema_column);
    let target_type = target_desc.require_primitive_type()?;
    if source_desc.require_primitive_type()? != target_type {
        return Err(TableError::Storage(format!(
            "cannot clone \"{source_column}\" into \"{target_column}\" with a different primitive type"
        )));
    }
    if require_complex32 && target_type != casa_core::PrimitiveType::Complex32 {
        return Err(TableError::Storage(format!(
            "Complex32 clone fill requires Complex32 column, got {target_type:?}"
        )));
    }
    target_desc.data_manager_type = source_dm.type_name.clone();
    target_desc.data_manager_group = target_data_manager_name.to_string();
    target_desc.keywords = custom_keywords
        .cloned()
        .unwrap_or_else(|| source_desc.keywords.clone());
    Ok((source_dm, target_desc))
}
