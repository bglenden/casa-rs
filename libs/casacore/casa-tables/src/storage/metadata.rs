// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Read and parse the `table.info` file from a table directory.
///
/// Returns a default `TableInfo` if the file is missing or unreadable.
pub(crate) fn load_table_info(table_path: &Path) -> TableInfo {
    let info_path = table_path.join(TABLE_INFO_FILE);
    match fs::read_to_string(&info_path) {
        Ok(contents) => TableInfo::parse(&contents),
        Err(_) => TableInfo::default(),
    }
}

/// Build [`DataManagerInfo`] from the parsed table.dat contents.
pub(crate) fn extract_dm_info(
    table_path: &Path,
    table_dat: &table_control::TableDatContents,
) -> Vec<DataManagerInfo> {
    table_dat
        .column_set
        .data_managers
        .iter()
        .map(|dm| {
            let members = || {
                table_dat
                    .column_set
                    .columns
                    .iter()
                    .enumerate()
                    .filter(|(_, pc)| pc.dm_seq_nr == dm.seq_nr)
            };
            let columns: Vec<String> = members().map(|(_, pc)| pc.original_name.clone()).collect();
            // StandardStMan and IncrementalStMan keep their name in their
            // blob, StManAipsIO and the tiled managers in the header of
            // their file (the NAME they were bound with, which a column's
            // declared group need not equal); any other is named by the group
            // its columns declare (the column set lists its columns in the
            // table description's order).
            let stored_name = match dm.type_name.as_str() {
                "StandardStMan" => standard_stman::dm_name_from_blob(&dm.data),
                "IncrementalStMan" => incremental_stman::dm_name_from_blob(&dm.data),
                "StManAipsIO" => stman_aipsio::name_from_file(
                    &table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", dm.seq_nr)),
                ),
                "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {
                    tiled_stman::name_from_file(
                        &table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", dm.seq_nr)),
                    )
                }
                _ => None,
            };
            let name = stored_name.unwrap_or_else(|| {
                members()
                    .find_map(|(index, _)| table_dat.table_desc.columns.get(index))
                    .map(|desc| desc.data_manager_group.clone())
                    .unwrap_or_default()
            });
            DataManagerInfo {
                dm_type: dm.type_name.clone(),
                name,
                seq_nr: dm.seq_nr,
                columns,
            }
        })
        .collect()
}

const MAX_VIRTUAL_TABLE_NESTING: usize = 64;

pub(super) fn table_control_path(table_path: &Path) -> Result<PathBuf, StorageError> {
    if !table_path.exists() {
        return Err(StorageError::MissingPath(table_path.to_path_buf()));
    }
    let control_path = table_path.join(TABLE_CONTROL_FILE);
    if !control_path.is_file() {
        return Err(StorageError::MissingControlFile(control_path));
    }
    Ok(control_path)
}

pub(super) fn checked_row_count(
    table_dat: &TableDatContents,
    table_path: &Path,
    row_hint: Option<u64>,
) -> Result<usize, StorageError> {
    let rows = table_dat.effective_row_count(table_path, row_hint);
    usize::try_from(rows).map_err(|_| {
        StorageError::FormatMismatch(format!("table row count {rows} overflows usize"))
    })
}

pub(super) fn table_col_desc(
    table_dat: &TableDatContents,
    desc_idx: usize,
) -> Result<&table_control::ColumnDescContents, StorageError> {
    table_dat.table_desc.columns.get(desc_idx).ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "column descriptor index {desc_idx} out of range ({} columns)",
            table_dat.table_desc.columns.len()
        ))
    })
}

pub(super) fn enter_virtual_table(
    table_path: &Path,
    visited: &mut HashSet<PathBuf>,
) -> Result<PathBuf, StorageError> {
    let real = fs::canonicalize(table_path)?;
    if visited.len() >= MAX_VIRTUAL_TABLE_NESTING || !visited.insert(real.clone()) {
        return Err(StorageError::FormatMismatch(
            "concatenation or reference table is cyclic or exceeds maximum nesting depth".into(),
        ));
    }
    Ok(real)
}

impl CompositeStorage {
    pub(crate) fn extract_dm_info(
        table_path: &Path,
        table_dat: &table_control::TableDatContents,
    ) -> Vec<DataManagerInfo> {
        extract_dm_info(table_path, table_dat)
    }

    pub(super) fn load_ref_visited(
        &self,
        table_path: &Path,
        ref_dat: &RefTableDatContents,
        metadata_only: bool,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<StorageSnapshot, StorageError> {
        let real = enter_virtual_table(table_path, visited)?;
        let result =
            self.load_ref_table_projected_visited(table_path, ref_dat, metadata_only, visited);
        visited.remove(&real);
        result
    }

    pub(super) fn load_concat_visited(
        &self,
        table_path: &Path,
        concat_dat: &table_control::ConcatTableDatContents,
        metadata_only: bool,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<StorageSnapshot, StorageError> {
        let real = enter_virtual_table(table_path, visited)?;
        let result = if metadata_only {
            self.load_concat_metadata_with_visited(table_path, concat_dat, visited)
        } else {
            self.load_concat_table_with_visited(table_path, concat_dat, visited)
        };
        visited.remove(&real);
        result
    }

    pub(crate) fn load_with_row_hint(
        &self,
        table_path: &Path,
        row_hint: Option<u64>,
    ) -> Result<StorageSnapshot, StorageError> {
        self.load_with_row_hint_visited(table_path, row_hint, &mut HashSet::new())
    }

    pub(super) fn load_with_row_hint_visited(
        &self,
        table_path: &Path,
        row_hint: Option<u64>,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<StorageSnapshot, StorageError> {
        let control_path = table_control_path(table_path)?;
        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => {
                self.load_plain_table_filtered(table_path, &table_dat, row_hint, None)
            }
            TableDatResult::Ref(ref_dat) => {
                self.load_ref_visited(table_path, &ref_dat, false, visited)
            }
            TableDatResult::Concat(concat_dat) => {
                self.load_concat_visited(table_path, &concat_dat, false, visited)
            }
        }
    }

    pub(crate) fn load_selected_columns_with_row_hint(
        &self,
        table_path: &Path,
        columns: &[&str],
        row_hint: Option<u64>,
    ) -> Result<StorageSnapshot, StorageError> {
        let control_path = table_control_path(table_path)?;
        let requested_columns: HashSet<&str> = columns.iter().copied().collect();
        let mut snapshot = match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => self.load_plain_table_filtered(
                table_path,
                &table_dat,
                row_hint,
                Some(&requested_columns),
            )?,
            TableDatResult::Ref(ref_dat) => {
                let mut snapshot =
                    self.load_ref_visited(table_path, &ref_dat, false, &mut HashSet::new())?;
                for undefined in &mut snapshot.undefined_cells {
                    undefined.retain(|column| requested_columns.contains(column.as_str()));
                }
                snapshot
            }
            TableDatResult::Concat(concat_dat) => {
                let mut snapshot =
                    self.load_concat_visited(table_path, &concat_dat, false, &mut HashSet::new())?;
                for undefined in &mut snapshot.undefined_cells {
                    undefined.retain(|column| requested_columns.contains(column.as_str()));
                }
                snapshot
            }
        };
        for row in &mut snapshot.rows {
            *row = reorder_row_to_requested_columns(row, columns);
        }
        Ok(snapshot)
    }

    pub(crate) fn load_plain_selected_columns(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        columns: &[&str],
        row_hint: Option<u64>,
    ) -> Result<StorageSnapshot, StorageError> {
        let requested = columns.iter().copied().collect();
        let mut snapshot =
            self.load_plain_table_filtered(table_path, table_dat, row_hint, Some(&requested))?;
        for row in &mut snapshot.rows {
            *row = reorder_row_to_requested_columns(row, columns);
        }
        Ok(snapshot)
    }
}

impl CompositeStorage {
    pub(crate) fn load_metadata_only(
        &self,
        table_path: &Path,
    ) -> Result<StorageSnapshot, StorageError> {
        self.load_metadata_only_with_row_hint(table_path, None)
    }

    pub(crate) fn load_metadata_only_with_row_hint(
        &self,
        table_path: &Path,
        row_hint: Option<u64>,
    ) -> Result<StorageSnapshot, StorageError> {
        self.load_metadata_only_with_visited(table_path, row_hint, &mut HashSet::new())
    }

    pub(super) fn load_metadata_only_with_visited(
        &self,
        table_path: &Path,
        row_hint: Option<u64>,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<StorageSnapshot, StorageError> {
        let profile_open = table_open_profile_enabled();
        let load_started_at = std::time::Instant::now();
        if profile_open {
            tracing::debug!(target: TABLE_OPEN_PROFILE,
                "table_open_profile path={} stage=storage_load_metadata_only/start",
                table_path.display(),
            );
        }
        let control_path = table_control_path(table_path)?;
        if profile_open {
            tracing::debug!(target: TABLE_OPEN_PROFILE,
                "table_open_profile path={} stage=storage_load_metadata_only/check_paths elapsed_s={:.3}",
                table_path.display(),
                load_started_at.elapsed().as_secs_f64(),
            );
        }

        let table_dat = read_table_dat_dispatch(&control_path)?;
        if profile_open {
            tracing::debug!(target: TABLE_OPEN_PROFILE,
                "table_open_profile path={} stage=storage_load_metadata_only/read_table_dat elapsed_s={:.3}",
                table_path.display(),
                load_started_at.elapsed().as_secs_f64(),
            );
        }
        match table_dat {
            TableDatResult::Plain(table_dat) => {
                let snapshot = self.load_plain_table_metadata(table_path, table_dat, row_hint)?;
                if profile_open {
                    tracing::debug!(target: TABLE_OPEN_PROFILE,
                        "table_open_profile path={} stage=storage_load_metadata_only/plain_metadata rows={} dm_count={} elapsed_s={:.3}",
                        table_path.display(),
                        snapshot.row_count,
                        snapshot.dm_info.len(),
                        load_started_at.elapsed().as_secs_f64(),
                    );
                }
                Ok(snapshot)
            }
            TableDatResult::Ref(reference) => {
                self.load_ref_visited(table_path, &reference, true, visited)
            }
            TableDatResult::Concat(concat) => {
                self.load_concat_visited(table_path, &concat, true, visited)
            }
        }
    }
}

impl CompositeStorage {
    pub(crate) fn load_plain_rows_only(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        row_hint: Option<u64>,
    ) -> Result<(Vec<RecordValue>, Vec<HashSet<String>>), StorageError> {
        let loaded = self.load_plain_rows_core(table_path, table_dat, row_hint, None)?;
        Ok((loaded.rows, loaded.undefined_cells))
    }

    fn load_plain_rows_core(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        row_hint: Option<u64>,
        requested_columns: Option<&HashSet<&str>>,
    ) -> Result<LoadedPlainRows, StorageError> {
        let nrrow = checked_row_count(table_dat, table_path, row_hint)?;

        // Pre-validate active physical managers, data-file presence, and
        // descriptor indices before allocating `nrrow` row slots so a corrupt
        // header cannot abort the process with OOM before returning an error.
        let mut active_managers = Vec::new();
        for dm in &table_dat.column_set.data_managers {
            if is_virtual_engine(&dm.type_name) {
                continue; // Handled in pass 2.
            }
            let all_bound_cols: Vec<(usize, &_)> = table_dat
                .column_set
                .columns
                .iter()
                .enumerate()
                .filter(|(_, pc)| pc.dm_seq_nr == dm.seq_nr)
                .collect();
            let bound_cols: Vec<(usize, &_)> = all_bound_cols
                .iter()
                .copied()
                .filter(|(_, pc)| {
                    requested_columns
                        .is_none_or(|requested| requested.contains(pc.original_name.as_str()))
                })
                .collect();
            if bound_cols.is_empty() {
                continue;
            }
            for &(desc_idx, _) in &all_bound_cols {
                let _ = table_col_desc(table_dat, desc_idx)?;
            }
            let data_path = table_path.join(format!("{}{}", TABLE_DATA_FILE_PREFIX, dm.seq_nr));
            match dm.type_name.as_str() {
                "StManAipsIO" | "StandardStMan" | "IncrementalStMan" => {
                    if !data_file::DataFile::is_file(&data_path) {
                        return Err(StorageError::MissingDataFile(data_path));
                    }
                }
                asdm_stman::TYPE
                | "TiledColumnStMan"
                | "TiledShapeStMan"
                | "TiledCellStMan"
                | "TiledDataStMan" => {}
                other => {
                    return Err(StorageError::UnsupportedDataManager(other.to_string()));
                }
            }
            active_managers.push((dm, data_path, all_bound_cols, bound_cols));
        }

        let mut rows: Vec<RecordValue> = Vec::new();
        rows.try_reserve_exact(nrrow).map_err(|_| {
            StorageError::FormatMismatch(format!(
                "table row count {nrrow} exceeds available memory"
            ))
        })?;
        rows.resize_with(nrrow, RecordValue::default);

        let mut undefined_cells: Vec<HashSet<String>> = Vec::new();
        undefined_cells.try_reserve_exact(nrrow).map_err(|_| {
            StorageError::FormatMismatch(format!(
                "table row count {nrrow} exceeds available memory"
            ))
        })?;
        undefined_cells.resize_with(nrrow, HashSet::new);

        // Pass 1: Load stored columns from storage managers.
        for (dm, data_path, all_bound_cols, bound_cols) in active_managers {
            match dm.type_name.as_str() {
                asdm_stman::TYPE => {
                    asdm_stman::fill_rows(table_dat, dm.seq_nr, &bound_cols, &mut rows)?
                }
                "StManAipsIO" => {
                    load_stman_aipsio_columns(
                        &data_path,
                        &table_dat.table_desc.columns,
                        &all_bound_cols,
                        &mut rows,
                        &mut undefined_cells,
                        nrrow,
                        ByteOrder::BigEndian,
                    )
                    .map_err(|err| {
                        StorageError::FormatMismatch(format!(
                            "while loading {} seq {} from {}: {err}",
                            dm.type_name,
                            dm.seq_nr,
                            data_path.display()
                        ))
                    })?;
                }
                "StandardStMan" => {
                    load_ssm_columns(
                        &data_path,
                        &dm.data,
                        &table_dat.table_desc.columns,
                        &all_bound_cols,
                        &mut rows,
                        &mut undefined_cells,
                        requested_columns,
                    )
                    .map_err(|err| {
                        StorageError::FormatMismatch(format!(
                            "while loading {} seq {} from {}: {err}",
                            dm.type_name,
                            dm.seq_nr,
                            data_path.display()
                        ))
                    })?;
                }
                "IncrementalStMan" => {
                    load_ism_columns(
                        &data_path,
                        &dm.data,
                        &table_dat.table_desc.columns,
                        &all_bound_cols,
                        &mut rows,
                        &mut undefined_cells,
                        requested_columns,
                    )
                    .map_err(|err| {
                        StorageError::FormatMismatch(format!(
                            "while loading {} seq {} from {}: {err}",
                            dm.type_name,
                            dm.seq_nr,
                            data_path.display()
                        ))
                    })?;
                }
                "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {
                    tiled_stman::load_tiled_columns(
                        table_path,
                        dm,
                        &table_dat.table_desc,
                        &bound_cols,
                        &mut rows,
                        &mut undefined_cells,
                        nrrow,
                    )
                    .map_err(|err| {
                        StorageError::FormatMismatch(format!(
                            "while loading {} seq {} from {}: {err}",
                            dm.type_name,
                            dm.seq_nr,
                            data_path.display()
                        ))
                    })?;
                }
                other => {
                    return Err(StorageError::UnsupportedDataManager(other.to_string()));
                }
            }
        }

        // Pass 2: Materialize virtual columns.
        // Only clone rows if there are virtual engines that need the stored
        // snapshot — avoids an O(rows × cols) clone for tables with no
        // virtual columns (the common case for MS subtables).
        let virtual_columns = materialize_virtual_columns(
            table_path,
            table_dat,
            nrrow,
            requested_columns,
            &mut rows,
            &mut undefined_cells,
        )?;
        Ok(LoadedPlainRows {
            rows,
            undefined_cells,
            virtual_columns,
        })
    }

    /// Load a PlainTable from table.dat contents and data files.
    ///
    /// Uses two-pass loading:
    /// - Pass 1: Load stored columns from storage managers (StManAipsIO, StandardStMan).
    /// - Pass 2: Materialize virtual columns from virtual engines.
    /// - Pass 3: Reject any remaining unknown DM types.
    pub(crate) fn load_plain_table_filtered(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        row_hint: Option<u64>,
        requested_columns: Option<&HashSet<&str>>,
    ) -> Result<StorageSnapshot, StorageError> {
        if let Some(requested_columns) = requested_columns
            && table_dat
                .column_set
                .data_managers
                .iter()
                .any(|dm| is_virtual_engine(&dm.type_name))
        {
            let mut snapshot =
                self.load_plain_table_filtered(table_path, table_dat, row_hint, None)?;
            for row in &mut snapshot.rows {
                let mut fields = std::mem::take(row).into_fields();
                fields.retain(|field| requested_columns.contains(field.name.as_str()));
                *row = RecordValue::new(fields);
            }
            for undefined in &mut snapshot.undefined_cells {
                undefined.retain(|column| requested_columns.contains(column.as_str()));
            }
            snapshot
                .column_keywords
                .retain(|name, _| requested_columns.contains(name.as_str()));
            return Ok(snapshot);
        }

        let schema = table_dat.to_table_schema()?;
        let keywords = table_dat.table_desc.table_keywords.clone();
        let column_keywords: HashMap<String, RecordValue> = table_dat
            .table_desc
            .columns
            .iter()
            .filter(|c| {
                requested_columns.is_none_or(|requested| requested.contains(c.col_name.as_str()))
            })
            .filter(|c| !c.keywords.fields().is_empty())
            .map(|c| (c.col_name.clone(), c.keywords.clone()))
            .collect();
        let LoadedPlainRows {
            mut rows,
            mut undefined_cells,
            virtual_columns,
        } = self.load_plain_rows_core(table_path, table_dat, row_hint, requested_columns)?;

        let table_info = load_table_info(table_path);

        // Build DM info from table.dat entries.
        let dm_info = extract_dm_info(table_path, table_dat);

        if let Some(requested_columns) = requested_columns {
            for row in &mut rows {
                let mut fields = std::mem::take(row).into_fields();
                fields.retain(|field| requested_columns.contains(field.name.as_str()));
                *row = RecordValue::new(fields);
            }
            for undefined in &mut undefined_cells {
                undefined.retain(|column| requested_columns.contains(column.as_str()));
            }
        }

        Ok(StorageSnapshot {
            row_count: rows.len(),
            rows,
            undefined_cells,
            keywords,
            private_keywords: table_dat.table_desc.private_keywords.clone(),
            column_keywords,
            schema: Some(schema),
            table_info,
            virtual_columns,
            virtual_bindings: Vec::new(),
            dm_info,
            retained_read_metadata: None,
        })
    }
}

struct LoadedPlainRows {
    rows: Vec<RecordValue>,
    undefined_cells: Vec<HashSet<String>>,
    virtual_columns: HashSet<String>,
}

fn materialize_virtual_columns(
    table_path: &Path,
    table_dat: &TableDatContents,
    nrrow: usize,
    requested_columns: Option<&HashSet<&str>>,
    rows: &mut [RecordValue],
    undefined_cells: &mut [HashSet<String>],
) -> Result<HashSet<String>, StorageError> {
    let mut virtual_columns = HashSet::new();
    let mut stored_rows: Option<Vec<RecordValue>> = None;
    for dm in &table_dat.column_set.data_managers {
        if !is_virtual_engine(&dm.type_name) {
            continue;
        }

        let engine = lookup_engine(&dm.type_name)
            .ok_or_else(|| StorageError::UnsupportedDataManager(dm.type_name.clone()))?;

        let bound_cols: Vec<(usize, &_)> = table_dat
            .column_set
            .columns
            .iter()
            .enumerate()
            .filter(|(_, pc)| pc.dm_seq_nr == dm.seq_nr)
            .filter(|(_, pc)| {
                requested_columns
                    .is_none_or(|requested| requested.contains(pc.original_name.as_str()))
            })
            .collect();

        if bound_cols.is_empty() {
            continue;
        }

        for &(desc_idx, _) in &bound_cols {
            let desc = table_col_desc(table_dat, desc_idx)?;
            virtual_columns.insert(desc.col_name.clone());
        }

        let stored = stored_rows.get_or_insert_with(|| rows.to_vec());
        let ctx = VirtualContext {
            col_descs: &table_dat.table_desc.columns,
            table_keywords: Some(&table_dat.table_desc.table_keywords),
            rows: stored,
            table_path,
            nrrow,
        };

        engine.materialize_with_undefined(&ctx, &bound_cols, rows, undefined_cells)?;
    }
    Ok(virtual_columns)
}

impl CompositeStorage {
    pub(super) fn load_plain_table_metadata(
        &self,
        table_path: &Path,
        table_dat: TableDatContents,
        row_hint: Option<u64>,
    ) -> Result<StorageSnapshot, StorageError> {
        let schema = table_dat.to_table_schema()?;
        let keywords = table_dat.table_desc.table_keywords.clone();
        let column_keywords: HashMap<String, RecordValue> = table_dat
            .table_desc
            .columns
            .iter()
            .filter(|c| !c.keywords.fields().is_empty())
            .map(|c| (c.col_name.clone(), c.keywords.clone()))
            .collect();
        let mut virtual_columns = HashSet::new();
        for dm in &table_dat.column_set.data_managers {
            if !is_virtual_engine(&dm.type_name) {
                continue;
            }
            for plain_col in &table_dat.column_set.columns {
                if plain_col.dm_seq_nr != dm.seq_nr {
                    continue;
                }
                virtual_columns.insert(plain_col.original_name.clone());
            }
        }

        let row_count = checked_row_count(&table_dat, table_path, row_hint)?;
        let dm_info = extract_dm_info(table_path, &table_dat);
        let private_keywords = table_dat.table_desc.private_keywords.clone();
        let retained_read_metadata = Some(RetainedTableReadMetadata::open(table_path, table_dat)?);

        Ok(StorageSnapshot {
            row_count,
            rows: Vec::new(),
            undefined_cells: Vec::new(),
            keywords,
            private_keywords,
            column_keywords,
            schema: Some(schema),
            table_info: load_table_info(table_path),
            virtual_columns,
            virtual_bindings: Vec::new(),
            dm_info,
            retained_read_metadata,
        })
    }

    pub(super) fn load_ref_table_projected_visited(
        &self,
        path: &Path,
        reference: &RefTableDatContents,
        metadata_only: bool,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<StorageSnapshot, StorageError> {
        let parent_path = add_directory_for_link(&reference.parent_relative_path, path);
        let mut parent = if metadata_only {
            self.load_metadata_only_with_visited(&parent_path, None, visited)?
        } else {
            self.load_with_row_hint_visited(&parent_path, None, visited)?
        };
        let names: Vec<_> = reference
            .column_names
            .iter()
            .map(|name| {
                let base = reference
                    .column_name_map
                    .iter()
                    .find(|(view, _)| view == name)
                    .map_or(name, |(_, base)| base);
                (name, base)
            })
            .collect();
        let parent_rows = parent.row_count as u64;
        if reference.row_map.iter().any(|&row| row >= parent_rows) {
            return Err(StorageError::FormatMismatch(format!(
                "RefTable references a row beyond its parent ({parent_rows} rows)"
            )));
        }
        let mut rows = Vec::new();
        let mut undefined_cells = Vec::new();
        if !metadata_only {
            rows.try_reserve_exact(reference.row_map.len())
                .map_err(|_| {
                    StorageError::FormatMismatch(format!(
                        "RefTable row count {} exceeds available memory",
                        reference.row_map.len()
                    ))
                })?;
            undefined_cells
                .try_reserve_exact(reference.row_map.len())
                .map_err(|_| {
                    StorageError::FormatMismatch(format!(
                        "RefTable row count {} exceeds available memory",
                        reference.row_map.len()
                    ))
                })?;
            let move_rows = parent.schema.as_ref().is_some_and(|schema| {
                names.len() == schema.columns().len()
                    && names
                        .iter()
                        .zip(schema.columns())
                        .all(|((name, base), column)| {
                            name == base && name.as_str() == column.name()
                        })
            }) && {
                let mut seen = vec![false; parent.rows.len()];
                reference.row_map.iter().all(|&row| {
                    seen.get_mut(row as usize)
                        .is_some_and(|seen| !std::mem::replace(seen, true))
                })
            };
            let move_layout = move_rows
                .then(|| {
                    parent
                        .rows
                        .first()
                        .and_then(|row| full_projection_layout(row.fields(), &names))
                })
                .flatten();
            for &row in &reference.row_map {
                let index = row as usize;
                if index >= parent.rows.len() {
                    return Err(StorageError::FormatMismatch(format!(
                        "RefTable references missing parent row {row}"
                    )));
                }
                if let Some(reorder) = &move_layout
                    && parent.rows[index].fields().len() == reorder.names.len()
                    && parent.rows[index]
                        .fields()
                        .iter()
                        .zip(&reorder.names)
                        .all(|(field, name)| &field.name == name)
                {
                    let mut owned = std::mem::take(&mut parent.rows[index]);
                    let fields = owned.fields_mut();
                    for &(a, b) in &reorder.swaps {
                        fields.swap(a, b);
                    }
                    rows.push(owned);
                    undefined_cells.push(
                        parent
                            .undefined_cells
                            .get_mut(index)
                            .map(std::mem::take)
                            .unwrap_or_default(),
                    );
                    continue;
                }
                let fields = &parent.rows[index];
                rows.push(RecordValue::new(
                    names
                        .iter()
                        .filter_map(|(name, base)| {
                            fields
                                .get(base.as_str())
                                .map(|value| RecordField::new(name.as_str(), value.clone()))
                        })
                        .collect(),
                ));
                let parent_undef = parent.undefined_cells.get(index);
                undefined_cells.push(
                    names
                        .iter()
                        .filter(|(_, base)| {
                            parent_undef.is_some_and(|set| set.contains(base.as_str()))
                        })
                        .map(|(name, _)| (*name).clone())
                        .collect(),
                );
            }
        }
        let schema = parent
            .schema
            .map(|parent| {
                let columns = names
                    .iter()
                    .map(|(name, base)| {
                        parent
                            .column(base)
                            .cloned()
                            .map(|column| column.renamed((*name).clone()))
                            .ok_or_else(|| {
                                StorageError::Schema(format!(
                                    "RefTable references missing parent column {base}"
                                ))
                            })
                    })
                    .collect::<Result<Vec<_>, _>>()?;
                TableSchema::new(columns).map_err(StorageError::from)
            })
            .transpose()?;
        let mut keywords = parent.keywords;
        rebase_table_keywords(&mut keywords, &parent_path, path);
        let column_keywords = names
            .iter()
            .filter_map(|&(name, base)| {
                parent
                    .column_keywords
                    .get(base)
                    .cloned()
                    .map(|mut keywords| {
                        rebase_table_keywords(&mut keywords, &parent_path, path);
                        (name.clone(), keywords)
                    })
            })
            .collect();
        let dm_info = parent
            .dm_info
            .into_iter()
            .filter(|manager| manager.dm_type == asdm_stman::TYPE)
            .filter_map(|mut manager| {
                let columns = names
                    .iter()
                    .filter(|(_, base)| manager.columns.contains(base))
                    .map(|(view, _)| (*view).clone())
                    .collect::<Vec<_>>();
                manager.columns = columns;
                (!manager.columns.is_empty()).then_some(manager)
            })
            .collect();
        Ok(StorageSnapshot {
            row_count: reference.row_map.len(),
            rows,
            undefined_cells,
            keywords,
            private_keywords: RecordValue::default(),
            column_keywords,
            schema,
            table_info: load_table_info(path),
            virtual_columns: HashSet::new(),
            virtual_bindings: Vec::new(),
            dm_info,
            retained_read_metadata: None,
        })
    }

    /// Save a RefTable to disk (table.dat + table.info only, no data files).
    pub(crate) fn save_ref_table(
        &self,
        table_path: &Path,
        contents: &RefTableDatContents,
        table_info: &TableInfo,
    ) -> Result<(), StorageError> {
        let control_path = table_path.join(TABLE_CONTROL_FILE);
        if control_path.exists()
            && !matches!(
                table_control::read_table_link(&control_path)?,
                table_control::TableLink::Reference { .. }
            )
        {
            return Err(StorageError::FormatMismatch(
                "cannot overwrite an existing plain or concatenated table with a RefTable".into(),
            ));
        }
        fs::create_dir_all(table_path)?;
        write_ref_table_dat(&control_path, contents)?;
        write_table_info_atomically(table_path, table_info)?;
        Ok(())
    }

    /// Load a ConcatTable by opening all constituent tables and collecting rows.
    ///
    /// Materializes the concatenation: all rows from all constituent tables
    /// are collected into a single `StorageSnapshot`. Keywords and schema
    /// come from the first constituent table.
    pub(super) fn load_concat_table_with_visited(
        &self,
        table_path: &Path,
        concat_dat: &table_control::ConcatTableDatContents,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<StorageSnapshot, StorageError> {
        let mut all_rows = Vec::new();
        let mut schema = None;
        let mut keywords = RecordValue::default();
        let mut column_keywords = HashMap::new();
        let mut undefined_cells = Vec::new();

        for (i, rel_path) in concat_dat.table_paths.iter().enumerate() {
            let abs_path = add_directory_for_link(rel_path, table_path);
            let sub_snapshot = self.load_with_row_hint_visited(&abs_path, None, visited)?;

            if i == 0 {
                schema = sub_snapshot.schema;
                keywords = sub_snapshot.keywords;
                column_keywords = sub_snapshot.column_keywords;
                rebase_table_keywords(&mut keywords, &abs_path, table_path);
                for record in column_keywords.values_mut() {
                    rebase_table_keywords(record, &abs_path, table_path);
                }
            } else {
                concat_projection::merge_member_schema(&mut schema, sub_snapshot.schema)?;
            }
            all_rows.extend(sub_snapshot.rows);
            undefined_cells.extend(sub_snapshot.undefined_cells);
        }

        let table_info = load_table_info(table_path);

        Ok(StorageSnapshot {
            row_count: all_rows.len(),
            rows: all_rows,
            undefined_cells,
            keywords,
            private_keywords: RecordValue::default(),
            column_keywords,
            schema,
            table_info,
            virtual_columns: HashSet::new(),
            virtual_bindings: Vec::new(),
            dm_info: vec![],
            retained_read_metadata: None,
        })
    }

    /// Save a ConcatTable to disk (table.dat + table.info only, no data files).
    pub(crate) fn save_concat_table(
        &self,
        table_path: &Path,
        contents: &table_control::ConcatTableDatContents,
        table_info: &TableInfo,
    ) -> Result<(), StorageError> {
        let control_path = table_path.join(TABLE_CONTROL_FILE);
        if control_path.exists()
            && !matches!(
                table_control::read_table_link(&control_path)?,
                table_control::TableLink::Concatenation
            )
        {
            return Err(StorageError::FormatMismatch(
                "cannot overwrite an existing plain or reference table with a ConcatTable".into(),
            ));
        }
        fs::create_dir_all(table_path)?;
        let staged = stage_table_file(table_path, "table.dat_tmp.")?;
        write_concat_table_dat(staged.path(), contents)?;
        staged.persist(&control_path).map_err(|error| error.error)?;
        write_table_info_atomically(table_path, table_info)?;
        Ok(())
    }
}

fn stage_table_file(
    table_path: &Path,
    prefix: &str,
) -> Result<tempfile::NamedTempFile, StorageError> {
    let mut builder = tempfile::Builder::new();
    builder.prefix(prefix);
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        builder.permissions(fs::Permissions::from_mode(0o666));
    }
    Ok(builder.tempfile_in(table_path)?)
}

fn write_table_info_atomically(
    table_path: &Path,
    table_info: &TableInfo,
) -> Result<(), StorageError> {
    use std::io::Write;
    let info_path = table_path.join(TABLE_INFO_FILE);
    let mut staged = stage_table_file(table_path, "table.info_tmp.")?;
    staged.write_all(table_info.to_string().as_bytes())?;
    staged.persist(&info_path).map_err(|error| error.error)?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnSchema, TableSchema};
    use casa_core::PrimitiveType;

    #[test]
    fn load_plain_rows_core_rejects_missing_file_and_huge_nrrow_without_oom() {
        let dir = tempfile::tempdir().unwrap();
        let schema =
            TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)]).unwrap();

        // Missing data file with huge nrrow must return MissingDataFile before allocating.
        let missing_dat = TableDatContents::from_snapshot(
            &schema,
            &RecordValue::default(),
            &HashMap::new(),
            u64::MAX / 2,
            "StandardStMan",
            &[],
            false,
        );
        let err = CompositeStorage
            .load_plain_rows_only(dir.path(), &missing_dat, None)
            .unwrap_err();
        assert!(matches!(err, StorageError::MissingDataFile(_)), "{err:?}");

        // Existing dummy data file with huge nrrow must fail via try_reserve_exact, not OOM abort.
        fs::write(dir.path().join("table.f0"), b"stub").unwrap();
        let err = CompositeStorage
            .load_plain_rows_only(dir.path(), &missing_dat, None)
            .unwrap_err();
        assert!(
            matches!(err, StorageError::FormatMismatch(ref msg) if msg.contains("memory")),
            "{err:?}"
        );

        // Unsupported DM with huge nrrow must return UnsupportedDataManager before allocating.
        let bad_dm = TableDatContents::from_snapshot(
            &schema,
            &RecordValue::default(),
            &HashMap::new(),
            u64::MAX / 2,
            "UnknownStMan",
            &[],
            false,
        );
        let err = CompositeStorage
            .load_plain_rows_only(dir.path(), &bad_dm, None)
            .unwrap_err();
        assert!(
            matches!(err, StorageError::UnsupportedDataManager(ref name) if name == "UnknownStMan"),
            "{err:?}"
        );
    }

    #[test]
    fn table_control_path_rejects_directory_named_table_dat() {
        let dir = tempfile::tempdir().unwrap();
        fs::create_dir(dir.path().join(TABLE_CONTROL_FILE)).unwrap();
        let err = CompositeStorage.load_metadata_only(dir.path()).unwrap_err();
        assert!(
            matches!(err, StorageError::MissingControlFile(_)),
            "{err:?}"
        );
    }
}
