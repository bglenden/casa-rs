// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

struct ScalarColumnBinding<'a> {
    dm: &'a table_control::DataManagerEntry,
    data_path: PathBuf,
    bound_descs: Vec<&'a table_control::ColumnDescContents>,
    target_col_idx: usize,
}

fn resolve_scalar_column_binding<'a>(
    table_path: &Path,
    table_dat: &'a TableDatContents,
    column: &str,
) -> Result<ScalarColumnBinding<'a>, StorageError> {
    let desc_idx = table_dat
        .table_desc
        .columns
        .iter()
        .position(|desc| desc.col_name == column)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!("scalar column '{column}' not found"))
        })?;
    let col_desc = &table_dat.table_desc.columns[desc_idx];
    if col_desc.is_array || col_desc.is_record() {
        return Err(StorageError::FormatMismatch(format!(
            "column '{column}' is not a scalar column"
        )));
    }

    let dm_seq_nr = table_dat
        .column_set
        .columns
        .iter()
        .find(|entry| entry.original_name == column)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "scalar column '{column}' missing ColumnSet binding"
            ))
        })?
        .dm_seq_nr;
    let dm = table_dat
        .column_set
        .data_managers
        .iter()
        .find(|dm| dm.seq_nr == dm_seq_nr)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "scalar column '{column}' missing data manager {dm_seq_nr}"
            ))
        })?;
    let mut bound_descs = Vec::new();
    let mut target_col_idx = None;
    for (candidate_desc_idx, entry) in table_dat.column_set.columns.iter().enumerate() {
        if entry.dm_seq_nr != dm.seq_nr {
            continue;
        }
        if candidate_desc_idx == desc_idx {
            target_col_idx = Some(bound_descs.len());
        }
        bound_descs.push(table_col_desc(table_dat, candidate_desc_idx)?);
    }
    let target_col_idx = target_col_idx.ok_or_else(|| {
        StorageError::FormatMismatch(format!(
            "scalar column '{column}' missing data-manager binding index"
        ))
    })?;
    let data_path = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", dm.seq_nr));
    Ok(ScalarColumnBinding {
        dm,
        data_path,
        bound_descs,
        target_col_idx,
    })
}

fn empty_required_scalar_column(
    col_desc: &table_control::ColumnDescContents,
) -> Result<RequiredScalarColumnData, StorageError> {
    if col_desc.is_array || col_desc.is_record() {
        return Err(StorageError::FormatMismatch(format!(
            "column '{}' is not a scalar column",
            col_desc.col_name
        )));
    }
    match col_desc.data_type {
        data_type::CasacoreDataType::TpBool => Ok(RequiredScalarColumnData::Bool(Vec::new())),
        data_type::CasacoreDataType::TpInt => Ok(RequiredScalarColumnData::Int32(Vec::new())),
        data_type::CasacoreDataType::TpFloat => Ok(RequiredScalarColumnData::Float32(Vec::new())),
        data_type::CasacoreDataType::TpDouble => Ok(RequiredScalarColumnData::Float64(Vec::new())),
        other => Err(StorageError::FormatMismatch(format!(
            "required scalar column '{}' has unsupported type {other:?}",
            col_desc.col_name
        ))),
    }
}

fn required_scalar_column_for_desc(
    values: &[Option<ScalarValue>],
    col_desc: &table_control::ColumnDescContents,
) -> Result<RequiredScalarColumnData, StorageError> {
    let expected = empty_required_scalar_column(col_desc)?;
    if values.is_empty() {
        return Ok(expected);
    }
    let read = required_scalar_column_from_optional_scalars(values, &col_desc.col_name)?;
    if std::mem::discriminant(&expected) != std::mem::discriminant(&read) {
        return Err(StorageError::FormatMismatch(format!(
            "required scalar column '{}' has an incompatible stored type",
            col_desc.col_name
        )));
    }
    Ok(read)
}

fn required_scalar_columns_from_optional_for_table(
    snapshot: &ScalarColumnSnapshot,
    table_dat: &TableDatContents,
    requested_columns: &HashSet<&str>,
) -> Result<RequiredScalarColumnSnapshot, StorageError> {
    if snapshot.row_count == 0 {
        let mut columns = HashMap::with_capacity(requested_columns.len());
        for &name in requested_columns {
            if let Some(col_desc) = table_dat
                .table_desc
                .columns
                .iter()
                .find(|desc| desc.col_name == name)
                && !col_desc.is_array
                && !col_desc.is_record()
            {
                columns.insert(name.to_string(), empty_required_scalar_column(col_desc)?);
            }
        }
        return Ok(RequiredScalarColumnSnapshot {
            row_count: 0,
            columns,
        });
    }
    required_scalar_columns_from_optional_snapshot(snapshot)
}

fn insert_required_column(
    columns: &mut HashMap<String, RequiredScalarColumnData>,
    name: String,
    values: RequiredScalarColumnData,
) -> Result<(), StorageError> {
    if columns.insert(name.clone(), values).is_some() {
        return Err(StorageError::FormatMismatch(format!(
            "required scalar column '{name}' loaded more than once"
        )));
    }
    Ok(())
}

fn require_data_file(data_path: &Path) -> Result<(), StorageError> {
    if !data_file::DataFile::is_file(data_path) {
        return Err(StorageError::MissingDataFile(data_path.to_path_buf()));
    }
    Ok(())
}

fn find_col_desc<'a>(
    table_dat: &'a TableDatContents,
    column: &str,
) -> Result<&'a table_control::ColumnDescContents, StorageError> {
    table_dat
        .table_desc
        .columns
        .iter()
        .find(|desc| desc.col_name == column)
        .ok_or_else(|| StorageError::FormatMismatch(format!("scalar column '{column}' not found")))
}

fn dm_bound_columns(
    table_dat: &TableDatContents,
    seq_nr: u32,
) -> Vec<(usize, &table_control::PlainColumnEntry)> {
    table_dat
        .column_set
        .columns
        .iter()
        .enumerate()
        .filter(|(_, entry)| entry.dm_seq_nr == seq_nr)
        .collect()
}

fn has_non_array_bound_column(
    table_dat: &TableDatContents,
    bound_cols: &[(usize, &table_control::PlainColumnEntry)],
) -> Result<bool, StorageError> {
    for &(desc_idx, _) in bound_cols {
        if !table_col_desc(table_dat, desc_idx)?.is_array {
            return Ok(true);
        }
    }
    Ok(false)
}

fn validate_bound_column_indices(
    table_dat: &TableDatContents,
    bound_cols: &[(usize, &table_control::PlainColumnEntry)],
) -> Result<(), StorageError> {
    for &(desc_idx, _) in bound_cols {
        let _ = table_col_desc(table_dat, desc_idx)?;
    }
    Ok(())
}

impl CompositeStorage {
    pub(crate) fn load_scalar_columns_with_row_hint(
        &self,
        table_path: &Path,
        row_hint: Option<u64>,
    ) -> Result<ScalarColumnSnapshot, StorageError> {
        let control_path = table_control_path(table_path)?;
        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => {
                self.load_plain_scalar_columns(table_path, &table_dat, row_hint)
            }
            TableDatResult::Ref(ref_dat) => {
                let snapshot =
                    self.load_ref_visited(table_path, &ref_dat, false, &mut HashSet::new())?;
                Ok(scalar_columns_from_snapshot(&snapshot))
            }
            TableDatResult::Concat(concat_dat) => {
                let snapshot =
                    self.load_concat_visited(table_path, &concat_dat, false, &mut HashSet::new())?;
                Ok(scalar_columns_from_snapshot(&snapshot))
            }
        }
    }

    pub(crate) fn load_named_scalar_columns_with_row_hint(
        &self,
        table_path: &Path,
        columns: &HashSet<&str>,
        row_hint: Option<u64>,
    ) -> Result<ScalarColumnSnapshot, StorageError> {
        self.load_named_scalar_columns_with_row_hint_visited(
            table_path,
            columns,
            row_hint,
            &mut HashSet::new(),
        )
    }

    fn load_named_scalar_columns_with_row_hint_visited(
        &self,
        table_path: &Path,
        columns: &HashSet<&str>,
        row_hint: Option<u64>,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<ScalarColumnSnapshot, StorageError> {
        let control_path = table_control_path(table_path)?;
        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => self.load_plain_scalar_columns_filtered(
                table_path,
                &table_dat,
                row_hint,
                Some(columns),
            ),
            TableDatResult::Concat(concat) => {
                let real = enter_virtual_table(table_path, visited)?;
                let result =
                    self.load_concat_named_scalars_visited(table_path, &concat, columns, visited);
                visited.remove(&real);
                result
            }
            TableDatResult::Ref(ref_dat) => {
                let snapshot = self.load_ref_visited(table_path, &ref_dat, false, visited)?;
                let mut scalar_columns = scalar_columns_from_snapshot(&snapshot);
                scalar_columns
                    .columns
                    .retain(|name, _| columns.contains(name.as_str()));
                Ok(scalar_columns)
            }
        }
    }

    fn load_concat_named_scalars_visited(
        &self,
        path: &Path,
        concat: &table_control::ConcatTableDatContents,
        names: &HashSet<&str>,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<ScalarColumnSnapshot, StorageError> {
        let mut result = ScalarColumnSnapshot {
            row_count: 0,
            columns: HashMap::new(),
        };
        for member in &concat.table_paths {
            let member_path = add_directory_for_link(member, path);
            let part = self.load_named_scalar_columns_with_row_hint_visited(
                &member_path,
                names,
                None,
                visited,
            )?;
            let prior_rows = result.row_count;
            let new_row_count = prior_rows.checked_add(part.row_count).ok_or_else(|| {
                StorageError::FormatMismatch("concat table row count overflows usize".to_string())
            })?;
            for (column, values) in part.columns {
                if values.len() != part.row_count {
                    return Err(StorageError::FormatMismatch(format!(
                        "concat member column '{column}' has {} rows, expected {}",
                        values.len(),
                        part.row_count
                    )));
                }
                let entry = result
                    .columns
                    .entry(column)
                    .or_insert_with(|| vec![None; prior_rows]);
                entry.extend(values);
            }
            for values in result.columns.values_mut() {
                if values.len() < new_row_count {
                    values.resize(new_row_count, None);
                }
            }
            result.row_count = new_row_count;
        }
        Ok(result)
    }

    pub(crate) fn load_named_required_scalar_columns_with_row_hint(
        &self,
        table_path: &Path,
        columns: &HashSet<&str>,
        row_hint: Option<u64>,
    ) -> Result<RequiredScalarColumnSnapshot, StorageError> {
        let control_path = table_control_path(table_path)?;
        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => self.load_plain_required_scalar_columns_filtered(
                table_path, &table_dat, row_hint, columns,
            ),
            TableDatResult::Ref(_) | TableDatResult::Concat(_) => {
                let scalar_columns =
                    self.load_named_scalar_columns_with_row_hint(table_path, columns, row_hint)?;
                required_scalar_columns_from_optional_snapshot(&scalar_columns)
            }
        }
    }

    pub(crate) fn load_scalar_column_with_row_hint(
        &self,
        table_path: &Path,
        column: &str,
        row_hint: Option<u64>,
    ) -> Result<Vec<Option<ScalarValue>>, StorageError> {
        self.load_scalar_column_with_row_hint_visited(
            table_path,
            column,
            row_hint,
            &mut HashSet::new(),
        )
    }

    fn load_scalar_column_with_row_hint_visited(
        &self,
        table_path: &Path,
        column: &str,
        row_hint: Option<u64>,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<Vec<Option<ScalarValue>>, StorageError> {
        let control_path = table_control_path(table_path)?;
        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => {
                self.load_plain_scalar_column(table_path, &table_dat, column, row_hint)
            }
            TableDatResult::Concat(concat) => {
                let real = enter_virtual_table(table_path, visited)?;
                let mut values = Vec::new();
                let result = (|| {
                    for member in &concat.table_paths {
                        let member_path = add_directory_for_link(member, table_path);
                        values.extend(self.load_scalar_column_with_row_hint_visited(
                            &member_path,
                            column,
                            None,
                            visited,
                        )?);
                    }
                    Ok(values)
                })();
                visited.remove(&real);
                result
            }
            TableDatResult::Ref(ref_dat) => {
                let snapshot = self.load_ref_visited(table_path, &ref_dat, false, visited)?;
                scalar_column_from_snapshot(&snapshot, column)
            }
        }
    }

    pub(crate) fn load_scalar_column_rows_with_row_hint(
        &self,
        table_path: &Path,
        column: &str,
        selected_rows: &[usize],
        row_hint: Option<u64>,
    ) -> Result<Vec<Option<ScalarValue>>, StorageError> {
        self.load_scalar_column_rows_in_layout(table_path, column, selected_rows, row_hint, false)
    }

    pub(crate) fn load_scalar_column_rows_in_layout(
        &self,
        table_path: &Path,
        column: &str,
        selected_rows: &[usize],
        row_hint: Option<u64>,
        preserve_ism_defaults: bool,
    ) -> Result<Vec<Option<ScalarValue>>, StorageError> {
        self.load_scalar_column_rows_in_layout_visited(
            table_path,
            column,
            selected_rows,
            row_hint,
            preserve_ism_defaults,
            &mut HashSet::new(),
        )
    }

    fn load_scalar_column_rows_in_layout_visited(
        &self,
        table_path: &Path,
        column: &str,
        selected_rows: &[usize],
        row_hint: Option<u64>,
        preserve_ism_defaults: bool,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<Vec<Option<ScalarValue>>, StorageError> {
        if selected_rows.is_empty() {
            return Ok(Vec::new());
        }

        let control_path = table_control_path(table_path)?;
        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => self.load_plain_scalar_column_rows_in_layout(
                table_path,
                &table_dat,
                column,
                selected_rows,
                row_hint,
                preserve_ism_defaults,
            ),
            TableDatResult::Concat(concat) => {
                let real = enter_virtual_table(table_path, visited)?;
                let result =
                    self.load_concat_rows(table_path, &concat, selected_rows, |path, local| {
                        self.load_scalar_column_rows_in_layout_visited(
                            path,
                            column,
                            local,
                            None,
                            preserve_ism_defaults,
                            visited,
                        )
                    });
                visited.remove(&real);
                result
            }
            TableDatResult::Ref(reference) => {
                if !reference.column_names.iter().any(|name| name == column) {
                    return Ok(vec![None; selected_rows.len()]);
                }
                let real = enter_virtual_table(table_path, visited)?;
                let parent = add_directory_for_link(&reference.parent_relative_path, table_path);
                let result = reference.parent_rows(selected_rows).and_then(|parents| {
                    // A full reference-row read retains the on-disk IncrementalStMan
                    // scalar values, including zero when the descriptor default is
                    // a different value. Projected reads keep that contract.
                    self.load_scalar_column_rows_in_layout_visited(
                        &parent,
                        reference.parent_column(column),
                        &parents,
                        None,
                        true,
                        visited,
                    )
                });
                visited.remove(&real);
                result
            }
        }
    }

    pub(crate) fn load_named_required_scalar_column_rows_with_row_hint(
        &self,
        table_path: &Path,
        columns: &HashSet<&str>,
        selected_rows: &[usize],
        row_hint: Option<u64>,
    ) -> Result<RequiredScalarColumnSnapshot, StorageError> {
        let control_path = table_control_path(table_path)?;
        let TableDatResult::Plain(table_dat) = read_table_dat_dispatch(&control_path)? else {
            let scalar_columns = columns
                .iter()
                .map(|column| {
                    self.load_scalar_column_rows_with_row_hint(
                        table_path,
                        column,
                        selected_rows,
                        row_hint,
                    )
                    .and_then(|values| {
                        required_scalar_column_from_optional_scalars(&values, column)
                            .map(|values| ((*column).to_string(), values))
                    })
                })
                .collect::<Result<HashMap<_, _>, _>>()?;
            return Ok(RequiredScalarColumnSnapshot {
                row_count: selected_rows.len(),
                columns: scalar_columns,
            });
        };

        self.load_named_required_scalar_column_rows_from_plain(
            table_path,
            &table_dat,
            columns,
            selected_rows,
            row_hint,
        )
    }

    pub(crate) fn load_named_required_scalar_column_rows_from_plain(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        columns: &HashSet<&str>,
        selected_rows: &[usize],
        row_hint: Option<u64>,
    ) -> Result<RequiredScalarColumnSnapshot, StorageError> {
        if columns
            .iter()
            .any(|column| column_is_virtual(table_dat, column))
        {
            let scalar_columns = columns
                .iter()
                .map(|&column| {
                    let col_desc = find_col_desc(table_dat, column)?;
                    let values = self.load_plain_scalar_column_rows(
                        table_path,
                        table_dat,
                        column,
                        selected_rows,
                        row_hint,
                    )?;
                    Ok((
                        column.to_string(),
                        required_scalar_column_for_desc(&values, col_desc)?,
                    ))
                })
                .collect::<Result<HashMap<_, _>, StorageError>>()?;
            return Ok(RequiredScalarColumnSnapshot {
                row_count: selected_rows.len(),
                columns: scalar_columns,
            });
        }

        let mut loaded = HashMap::with_capacity(columns.len());
        for dm in &table_dat.column_set.data_managers {
            let bound_cols = dm_bound_columns(table_dat, dm.seq_nr);
            let mut requested = Vec::new();
            for (dm_col_idx, &(desc_idx, entry)) in bound_cols.iter().enumerate() {
                if columns.contains(entry.original_name.as_str()) {
                    requested.push((dm_col_idx, table_col_desc(table_dat, desc_idx)?));
                }
            }
            if requested.is_empty() {
                continue;
            }
            let data_path = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", dm.seq_nr));
            match dm.type_name.as_str() {
                "StandardStMan" => {
                    require_data_file(&data_path)?;
                    let manager_cols = read_ssm_required_scalar_columns_rows(
                        &data_path,
                        &dm.data,
                        table_dat.standard.get(dm.seq_nr),
                        &requested,
                        selected_rows,
                    )?;
                    for (name, values) in manager_cols {
                        insert_required_column(&mut loaded, name, values)?;
                    }
                }
                "IncrementalStMan" => {
                    require_data_file(&data_path)?;
                    for &(_, desc) in &requested {
                        if loaded.contains_key(&desc.col_name) {
                            return Err(StorageError::FormatMismatch(format!(
                                "required scalar column '{}' loaded more than once",
                                desc.col_name
                            )));
                        }
                    }
                    read_ism_required_scalar_columns(
                        &data_path,
                        &dm.data,
                        table_dat.incremental.get(dm.seq_nr),
                        bound_cols.len(),
                        &requested,
                        IsmScalarRows::Selected(selected_rows),
                        &mut loaded,
                    )?;
                }
                _ => {}
            }
        }

        for &column in columns {
            if loaded.contains_key(column) {
                continue;
            }
            let col_desc = find_col_desc(table_dat, column)?;
            let values = self.load_plain_scalar_column_rows(
                table_path,
                table_dat,
                column,
                selected_rows,
                row_hint,
            )?;
            insert_required_column(
                &mut loaded,
                column.to_string(),
                required_scalar_column_for_desc(&values, col_desc)?,
            )?;
        }
        Ok(RequiredScalarColumnSnapshot {
            row_count: selected_rows.len(),
            columns: loaded,
        })
    }

    pub(crate) fn fill_named_required_scalar_column_rows_from_plain(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        selected_rows: &[usize],
        destinations: &mut [RequiredScalarColumnDestination<'_>],
    ) -> Result<(), StorageError> {
        let mut seen = HashSet::with_capacity(destinations.len());
        for destination in destinations.iter() {
            if !seen.insert(destination.column()) {
                return Err(StorageError::FormatMismatch(format!(
                    "required scalar reusable fill received duplicate destination column '{}'",
                    destination.column()
                )));
            }
            if column_is_virtual(table_dat, destination.column()) {
                return Err(StorageError::FormatMismatch(
                    "required scalar reusable fills do not support virtual columns".to_string(),
                ));
            }
        }

        let mut outputs = HashMap::with_capacity(destinations.len());
        for destination in destinations.iter_mut() {
            let values = match destination.values_mut() {
                RequiredScalarColumnValuesMut::Bool(values) => {
                    RequiredScalarColumnData::Bool(std::mem::take(*values))
                }
                RequiredScalarColumnValuesMut::Int32(values) => {
                    RequiredScalarColumnData::Int32(std::mem::take(*values))
                }
                RequiredScalarColumnValuesMut::Float32(values) => {
                    RequiredScalarColumnData::Float32(std::mem::take(*values))
                }
                RequiredScalarColumnValuesMut::Float64(values) => {
                    RequiredScalarColumnData::Float64(std::mem::take(*values))
                }
            };
            outputs.insert(destination.column().to_string(), values);
        }

        let fill_result = (|| {
            let mut loaded = HashSet::with_capacity(destinations.len());
            for dm in &table_dat.column_set.data_managers {
                let bound_cols = dm_bound_columns(table_dat, dm.seq_nr);
                let mut requested = Vec::new();
                for (dm_col_idx, &(desc_idx, entry)) in bound_cols.iter().enumerate() {
                    if destinations
                        .iter()
                        .any(|destination| destination.column() == entry.original_name)
                    {
                        requested.push((dm_col_idx, table_col_desc(table_dat, desc_idx)?));
                    }
                }
                if requested.is_empty() {
                    continue;
                }
                let data_path = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", dm.seq_nr));
                match dm.type_name.as_str() {
                    "StandardStMan" => {
                        require_data_file(&data_path)?;
                        read_ssm_required_scalar_columns_rows_reusing(
                            &data_path,
                            &dm.data,
                            table_dat.standard.get(dm.seq_nr),
                            &requested,
                            selected_rows,
                            &mut outputs,
                        )?;
                    }
                    "IncrementalStMan" => {
                        require_data_file(&data_path)?;
                        read_ism_required_scalar_columns(
                            &data_path,
                            &dm.data,
                            table_dat.incremental.get(dm.seq_nr),
                            bound_cols.len(),
                            &requested,
                            IsmScalarRows::Selected(selected_rows),
                            &mut outputs,
                        )?;
                    }
                    // StManAipsIO (and any other manager) through the
                    // general selected-row reader, as casacore reads it.
                    _ => {
                        for (_, desc) in &requested {
                            self.fill_required_scalar_column_rows_from_plain_reader(
                                table_path,
                                table_dat,
                                desc,
                                selected_rows,
                                &mut outputs,
                            )?;
                        }
                    }
                }
                loaded.extend(requested.iter().map(|(_, desc)| desc.col_name.as_str()));
            }
            for destination in destinations.iter() {
                if !loaded.contains(destination.column()) {
                    return Err(StorageError::FormatMismatch(format!(
                        "required scalar reusable fill did not load column '{}'",
                        destination.column()
                    )));
                }
            }
            Ok(())
        })();

        for destination in destinations.iter_mut() {
            let Some(values) = outputs.remove(destination.column()) else {
                continue;
            };
            match (destination.values_mut(), values) {
                (
                    RequiredScalarColumnValuesMut::Bool(destination),
                    RequiredScalarColumnData::Bool(values),
                ) => **destination = values,
                (
                    RequiredScalarColumnValuesMut::Int32(destination),
                    RequiredScalarColumnData::Int32(values),
                ) => **destination = values,
                (
                    RequiredScalarColumnValuesMut::Float32(destination),
                    RequiredScalarColumnData::Float32(values),
                ) => **destination = values,
                (
                    RequiredScalarColumnValuesMut::Float64(destination),
                    RequiredScalarColumnData::Float64(values),
                ) => **destination = values,
                _ => unreachable!("required scalar reusable fill preserves destination types"),
            }
        }
        fill_result
    }

    /// Fill one required scalar column's reusable buffer through the general
    /// selected-row reader. A buffer keeps its type; a column whose stored
    /// type differs is refused.
    fn fill_required_scalar_column_rows_from_plain_reader(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        col_desc: &table_control::ColumnDescContents,
        selected_rows: &[usize],
        outputs: &mut HashMap<String, RequiredScalarColumnData>,
    ) -> Result<(), StorageError> {
        let column = col_desc.col_name.as_str();
        let Some(buffer) = outputs.get_mut(column) else {
            return Err(StorageError::FormatMismatch(format!(
                "required selected-row column '{column}' has no destination: it is stored \
                 under another name"
            )));
        };
        let expected = empty_required_scalar_column(col_desc)?;
        if std::mem::discriminant(buffer) != std::mem::discriminant(&expected) {
            return Err(StorageError::FormatMismatch(format!(
                "required selected-row column '{column}' has an incompatible stored type"
            )));
        }
        let values =
            self.load_plain_scalar_column_rows(table_path, table_dat, column, selected_rows, None)?;
        if values.is_empty() {
            match buffer {
                RequiredScalarColumnData::Bool(values) => values.clear(),
                RequiredScalarColumnData::Int32(values) => values.clear(),
                RequiredScalarColumnData::Float32(values) => values.clear(),
                RequiredScalarColumnData::Float64(values) => values.clear(),
            }
            return Ok(());
        }
        *buffer = required_scalar_column_for_desc(&values, col_desc)?;
        Ok(())
    }
}

impl CompositeStorage {
    pub(super) fn load_plain_scalar_columns(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        row_hint: Option<u64>,
    ) -> Result<ScalarColumnSnapshot, StorageError> {
        self.load_plain_scalar_columns_filtered(table_path, table_dat, row_hint, None)
    }

    pub(crate) fn load_plain_scalar_column(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        column: &str,
        row_hint: Option<u64>,
    ) -> Result<Vec<Option<ScalarValue>>, StorageError> {
        if column_is_virtual(table_dat, column) {
            let snapshot = self.load_plain_table_filtered(table_path, table_dat, row_hint, None)?;
            return scalar_column_from_snapshot(&snapshot, column);
        }

        let binding = resolve_scalar_column_binding(table_path, table_dat, column)?;
        let nrrow = checked_row_count(table_dat, table_path, row_hint)?;

        if binding.dm.type_name == "StManAipsIO" {
            require_data_file(&binding.data_path)?;
            let dm_columns: Vec<_> = binding.bound_descs.iter().map(|&d| d.clone()).collect();
            if let Some(values) = read_stman_scalar_column(
                &binding.data_path,
                &dm_columns,
                binding.target_col_idx,
                ByteOrder::BigEndian,
            )? {
                return Ok(values);
            }
        }
        if binding.dm.type_name == "IncrementalStMan" {
            require_data_file(&binding.data_path)?;
            if let Some(values) = read_ism_scalar_column(
                &binding.data_path,
                &binding.dm.data,
                &binding.bound_descs,
                binding.target_col_idx,
                nrrow,
            )? {
                return Ok(values);
            }
        }

        let requested = HashSet::from([column]);
        let snapshot = self.load_plain_scalar_columns_filtered(
            table_path,
            table_dat,
            Some(nrrow as u64),
            Some(&requested),
        )?;
        snapshot.columns.get(column).cloned().ok_or_else(|| {
            StorageError::FormatMismatch(format!("scalar column '{column}' not found"))
        })
    }

    pub(crate) fn load_plain_scalar_columns_filtered(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        row_hint: Option<u64>,
        requested_columns: Option<&HashSet<&str>>,
    ) -> Result<ScalarColumnSnapshot, StorageError> {
        let nrrow = checked_row_count(table_dat, table_path, row_hint)?;

        if requested_columns.map_or_else(
            || {
                table_dat
                    .column_set
                    .data_managers
                    .iter()
                    .any(|dm| is_virtual_engine(&dm.type_name))
            },
            |columns| {
                columns
                    .iter()
                    .any(|column| column_is_virtual(table_dat, column))
            },
        ) {
            let snapshot = self.load_plain_table_filtered(table_path, table_dat, row_hint, None)?;
            let mut scalar_columns = scalar_columns_from_snapshot(&snapshot);
            if let Some(requested) = requested_columns {
                scalar_columns
                    .columns
                    .retain(|name, _| requested.contains(name.as_str()));
            }
            return Ok(scalar_columns);
        }

        let mut columns = HashMap::new();
        for dm in &table_dat.column_set.data_managers {
            let all_bound_cols = dm_bound_columns(table_dat, dm.seq_nr);
            if all_bound_cols.is_empty() {
                continue;
            }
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
            validate_bound_column_indices(table_dat, &all_bound_cols)?;
            let data_path = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", dm.seq_nr));

            match dm.type_name.as_str() {
                asdm_stman::TYPE => {
                    if has_non_array_bound_column(table_dat, &bound_cols)? {
                        return Err(StorageError::FormatMismatch(
                            "AsdmStMan does not support scalar columns".to_string(),
                        ));
                    }
                }
                "StManAipsIO" => {
                    require_data_file(&data_path)?;
                    collect_stman_scalar_columns(
                        &data_path,
                        &table_dat.table_desc.columns,
                        &all_bound_cols,
                        requested_columns,
                        nrrow,
                        ByteOrder::BigEndian,
                        &mut columns,
                    )?;
                }
                "StandardStMan" => {
                    require_data_file(&data_path)?;
                    collect_ssm_scalar_columns(
                        &data_path,
                        &dm.data,
                        &table_dat.table_desc.columns,
                        &all_bound_cols,
                        requested_columns,
                        nrrow,
                        &mut columns,
                    )?;
                }
                "IncrementalStMan" => {
                    require_data_file(&data_path)?;
                    collect_ism_scalar_columns(
                        &data_path,
                        &dm.data,
                        &table_dat.table_desc.columns,
                        &all_bound_cols,
                        requested_columns,
                        nrrow,
                        &mut columns,
                    )?;
                }
                "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {
                    if has_non_array_bound_column(table_dat, &bound_cols)? {
                        tiled_stman::collect_tiled_scalar_columns(
                            table_path,
                            dm,
                            &table_dat.table_desc,
                            &all_bound_cols,
                            requested_columns,
                            nrrow,
                            &mut columns,
                        )?;
                    }
                }
                other => {
                    return Err(StorageError::UnsupportedDataManager(other.to_string()));
                }
            }
        }

        if let Some(requested) = requested_columns {
            columns.retain(|name, _| requested.contains(name.as_str()));
        }

        Ok(ScalarColumnSnapshot {
            row_count: nrrow,
            columns,
        })
    }

    pub(crate) fn load_plain_required_scalar_columns_filtered(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        row_hint: Option<u64>,
        requested_columns: &HashSet<&str>,
    ) -> Result<RequiredScalarColumnSnapshot, StorageError> {
        let nrrow = checked_row_count(table_dat, table_path, row_hint)?;

        if requested_columns
            .iter()
            .any(|column| column_is_virtual(table_dat, column))
        {
            let scalar_columns = self.load_plain_scalar_columns_filtered(
                table_path,
                table_dat,
                row_hint,
                Some(requested_columns),
            )?;
            return required_scalar_columns_from_optional_for_table(
                &scalar_columns,
                table_dat,
                requested_columns,
            );
        }

        let mut active_managers = Vec::new();
        for dm in &table_dat.column_set.data_managers {
            let all_bound_cols = dm_bound_columns(table_dat, dm.seq_nr);
            if all_bound_cols.is_empty() {
                continue;
            }
            let bound_cols: Vec<(usize, &_)> = all_bound_cols
                .iter()
                .copied()
                .filter(|(_, pc)| requested_columns.contains(pc.original_name.as_str()))
                .collect();
            if bound_cols.is_empty() {
                continue;
            }
            validate_bound_column_indices(table_dat, &all_bound_cols)?;
            if dm.type_name == asdm_stman::TYPE {
                if has_non_array_bound_column(table_dat, &bound_cols)? {
                    return Err(StorageError::FormatMismatch(
                        "AsdmStMan does not support scalar columns".to_string(),
                    ));
                }
                continue;
            }
            if matches!(
                dm.type_name.as_str(),
                "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan"
            ) && has_non_array_bound_column(table_dat, &bound_cols)?
            {
                let scalar_columns = self.load_plain_scalar_columns_filtered(
                    table_path,
                    table_dat,
                    row_hint,
                    Some(requested_columns),
                )?;
                return required_scalar_columns_from_optional_for_table(
                    &scalar_columns,
                    table_dat,
                    requested_columns,
                );
            }
            active_managers.push((dm, all_bound_cols));
        }

        let columns_by_manager = std::thread::scope(|scope| {
            let mut handles = Vec::with_capacity(active_managers.len());
            let table_columns = &table_dat.table_desc.columns;
            for (dm, all_bound_cols) in active_managers {
                let data_path = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", dm.seq_nr));
                let dm_type = dm.type_name.as_str();
                let dm_data = dm.data.as_slice();
                handles.push(scope.spawn(move || {
                    let mut columns = HashMap::new();
                    match dm_type {
                        "StManAipsIO" => {
                            require_data_file(&data_path)?;
                            collect_stman_required_scalar_columns(
                                &data_path,
                                table_columns,
                                &all_bound_cols,
                                requested_columns,
                                nrrow,
                                ByteOrder::BigEndian,
                                &mut columns,
                            )?;
                        }
                        "StandardStMan" => {
                            require_data_file(&data_path)?;
                            collect_ssm_required_scalar_columns(
                                &data_path,
                                dm_data,
                                table_columns,
                                &all_bound_cols,
                                requested_columns,
                                nrrow,
                                &mut columns,
                            )?;
                        }
                        "IncrementalStMan" => {
                            require_data_file(&data_path)?;
                            collect_ism_required_scalar_columns(
                                &data_path,
                                dm_data,
                                table_columns,
                                &all_bound_cols,
                                requested_columns,
                                nrrow,
                                &mut columns,
                            )?;
                        }
                        "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan"
                        | "TiledDataStMan" => {}
                        other => {
                            return Err(StorageError::UnsupportedDataManager(other.to_string()));
                        }
                    }
                    Ok::<_, StorageError>(columns)
                }));
            }

            let mut columns_by_manager = Vec::with_capacity(handles.len());
            for handle in handles {
                columns_by_manager.push(handle.join().map_err(|_| {
                    StorageError::FormatMismatch(
                        "required scalar column loader thread panicked".to_string(),
                    )
                })??);
            }
            Ok::<_, StorageError>(columns_by_manager)
        })?;

        let mut columns = HashMap::new();
        for manager_columns in columns_by_manager {
            for (name, values) in manager_columns {
                insert_required_column(&mut columns, name, values)?;
            }
        }

        columns.retain(|name, _| requested_columns.contains(name.as_str()));

        Ok(RequiredScalarColumnSnapshot {
            row_count: nrrow,
            columns,
        })
    }

    pub(crate) fn load_plain_scalar_column_rows(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        column: &str,
        selected_rows: &[usize],
        row_hint: Option<u64>,
    ) -> Result<Vec<Option<ScalarValue>>, StorageError> {
        self.load_plain_scalar_column_rows_in_layout(
            table_path,
            table_dat,
            column,
            selected_rows,
            row_hint,
            false,
        )
    }

    pub(crate) fn load_plain_scalar_column_rows_in_layout(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        column: &str,
        selected_rows: &[usize],
        row_hint: Option<u64>,
        preserve_ism_defaults: bool,
    ) -> Result<Vec<Option<ScalarValue>>, StorageError> {
        if let Some(values) = self.selected_stored_scalars(
            table_path,
            table_dat,
            column,
            selected_rows,
            preserve_ism_defaults,
        )? {
            return Ok(values);
        }
        if column_is_virtual(table_dat, column) {
            let snapshot = self.load_plain_table_filtered(table_path, table_dat, row_hint, None)?;
            let values = scalar_column_from_snapshot(&snapshot, column)?;
            return Ok(select_scalar_rows(&values, selected_rows));
        }

        let values = self.load_plain_scalar_column(table_path, table_dat, column, row_hint)?;
        Ok(select_scalar_rows(&values, selected_rows))
    }

    /// Only use managers with a selected-row reader. Shape probes must never
    /// implicitly promote a scalar lookup to a snapshot or full-column read.
    pub(super) fn selected_stored_scalars(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        column: &str,
        selected_rows: &[usize],
        preserve_ism_defaults: bool,
    ) -> Result<Option<Vec<Option<ScalarValue>>>, StorageError> {
        if selected_rows.is_empty() {
            return Ok(Some(Vec::new()));
        }
        let binding = resolve_scalar_column_binding(table_path, table_dat, column)?;

        match binding.dm.type_name.as_str() {
            "StManAipsIO" => {
                require_data_file(&binding.data_path)?;
                let group_col_descs: Vec<_> =
                    binding.bound_descs.iter().map(|&d| d.clone()).collect();
                if let Some(values) = read_stman_scalar_column_rows(
                    &binding.data_path,
                    &group_col_descs,
                    binding.target_col_idx,
                    selected_rows,
                    ByteOrder::BigEndian,
                )? {
                    return Ok(Some(values));
                }
            }
            "StandardStMan" => {
                require_data_file(&binding.data_path)?;
                if let Some(values) = read_ssm_scalar_column_rows(
                    &binding.data_path,
                    &binding.dm.data,
                    table_dat.standard.get(binding.dm.seq_nr),
                    &binding.bound_descs,
                    binding.target_col_idx,
                    selected_rows,
                )? {
                    return Ok(Some(values));
                }
            }
            "IncrementalStMan" => {
                require_data_file(&binding.data_path)?;
                if let Some(values) = read_ism_scalar_column_rows(
                    &binding.data_path,
                    &binding.dm.data,
                    table_dat.incremental.get(binding.dm.seq_nr),
                    &binding.bound_descs,
                    binding.target_col_idx,
                    selected_rows,
                    preserve_ism_defaults,
                )? {
                    return Ok(Some(values));
                }
            }
            _ => {}
        }

        Ok(None)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{ColumnOptions, ColumnSchema, TableSchema};
    use crate::storage::table_control::ConcatTableDatContents;
    use crate::table::{DataManagerKind, Table, TableOptions};
    use casa_core::PrimitiveType;

    fn write_plain(path: &Path, manager: DataManagerKind, rows: &[Option<i32>], undefined: bool) {
        let mut col = ColumnSchema::scalar("ID", PrimitiveType::Int32);
        if undefined {
            col = col
                .with_options(ColumnOptions {
                    direct: false,
                    undefined: true,
                })
                .unwrap();
        }
        let mut table = Table::with_schema(TableSchema::new(vec![col]).unwrap());
        for &val in rows {
            let fields = val
                .map(|v| vec![RecordField::new("ID", Value::Scalar(ScalarValue::Int32(v)))])
                .unwrap_or_default();
            table.add_row(RecordValue::new(fields)).unwrap();
        }
        table
            .save(TableOptions::new(path).with_data_manager(manager))
            .unwrap();
    }

    fn save_ref(path: &Path, parent: &str, rows: Vec<u64>) {
        let nrrow = rows.len() as u64;
        let dat = RefTableDatContents {
            nrrow,
            big_endian: false,
            parent_relative_path: parent.to_string(),
            column_name_map: Vec::new(),
            column_names: vec!["ID".to_string()],
            parent_nrrow: nrrow,
            row_order: true,
            row_map: rows,
        };
        CompositeStorage
            .save_ref_table(path, &dat, &TableInfo::default())
            .unwrap();
    }

    fn save_concat(path: &Path, members: &[&str], nrrow: u64) {
        let dat = ConcatTableDatContents {
            nrrow,
            big_endian: false,
            table_paths: members.iter().map(|s| (*s).to_string()).collect(),
            sub_table_names: Vec::new(),
        };
        CompositeStorage
            .save_concat_table(path, &dat, &TableInfo::default())
            .unwrap();
    }

    fn assert_cyclic(err: StorageError) {
        assert!(
            matches!(err, StorageError::FormatMismatch(ref m) if m.contains("cyclic")),
            "{err:?}"
        );
    }

    #[test]
    fn cyclic_ref_and_concat_scalar_reads_fail_cleanly() {
        let dir = tempfile::tempdir().unwrap();
        let ref_dir = dir.path().join("self_ref");
        save_ref(&ref_dir, "self_ref", vec![0]);
        assert_cyclic(
            CompositeStorage
                .load_scalar_column_rows_with_row_hint(&ref_dir, "ID", &[0], None)
                .unwrap_err(),
        );

        let concat_dir = dir.path().join("self_concat");
        save_concat(&concat_dir, &["self_concat"], 1);
        let names = HashSet::from(["ID"]);
        assert_cyclic(
            CompositeStorage
                .load_named_scalar_columns_with_row_hint(&concat_dir, &names, None)
                .unwrap_err(),
        );
        assert_cyclic(
            CompositeStorage
                .load_scalar_column_with_row_hint(&concat_dir, "ID", None)
                .unwrap_err(),
        );
    }

    #[test]
    fn concat_named_scalars_preserves_alignment_when_member_omits_column() {
        let dir = tempfile::tempdir().unwrap();
        let p0 = dir.path().join("p0");
        let p1 = dir.path().join("p1");
        write_plain(&p0, DataManagerKind::StManAipsIO, &[None, None], true);
        write_plain(
            &p1,
            DataManagerKind::StManAipsIO,
            &[Some(10), Some(20)],
            true,
        );
        save_ref(&dir.path().join("r0"), "p0", vec![0, 1]);
        let concat = dir.path().join("concat");
        save_concat(&concat, &["r0", "p1"], 4);

        let snap = CompositeStorage
            .load_named_scalar_columns_with_row_hint(&concat, &HashSet::from(["ID"]), None)
            .unwrap();
        assert_eq!(snap.row_count, 4);
        assert_eq!(
            snap.columns.get("ID").unwrap(),
            &vec![
                None,
                None,
                Some(ScalarValue::Int32(10)),
                Some(ScalarValue::Int32(20))
            ]
        );
    }

    #[test]
    fn required_scalar_empty_selection_and_duplicate_destination_validation() {
        let dir = tempfile::tempdir().unwrap();
        write_plain(dir.path(), DataManagerKind::StManAipsIO, &[Some(7)], false);
        let TableDatResult::Plain(dat) =
            read_table_dat_dispatch(&dir.path().join(TABLE_CONTROL_FILE)).unwrap()
        else {
            panic!("expected plain table");
        };

        let empty = CompositeStorage
            .load_named_required_scalar_column_rows_from_plain(
                dir.path(),
                &dat,
                &HashSet::from(["ID"]),
                &[],
                None,
            )
            .unwrap();
        assert_eq!(empty.row_count, 0);
        assert!(matches!(
            empty.columns.get("ID"),
            Some(RequiredScalarColumnData::Int32(v)) if v.is_empty()
        ));

        let (mut a, mut b) = (vec![1_i32, 2], vec![3_i32, 4]);
        let mut dup = [
            RequiredScalarColumnDestination::new(
                "ID",
                RequiredScalarColumnValuesMut::Int32(&mut a),
            ),
            RequiredScalarColumnDestination::new(
                "ID",
                RequiredScalarColumnValuesMut::Int32(&mut b),
            ),
        ];
        let err = CompositeStorage
            .fill_named_required_scalar_column_rows_from_plain(dir.path(), &dat, &[0], &mut dup)
            .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(ref m) if m.contains("duplicate")));
        assert_eq!((a, b), (vec![1, 2], vec![3, 4]));

        let mut wrong = vec![1.0_f64];
        let mut mismatch = [RequiredScalarColumnDestination::new(
            "ID",
            RequiredScalarColumnValuesMut::Float64(&mut wrong),
        )];
        let err = CompositeStorage
            .fill_named_required_scalar_column_rows_from_plain(dir.path(), &dat, &[], &mut mismatch)
            .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(ref m) if m.contains("incompatible")));
        assert_eq!(wrong, vec![1.0]);
    }

    #[test]
    fn scalar_columns_load_skips_asdm_array_manager() {
        let dir = tempfile::tempdir().unwrap();
        write_plain(
            dir.path(),
            DataManagerKind::StandardStMan,
            &[Some(5), Some(9)],
            false,
        );
        let TableDatResult::Plain(mut dat) =
            read_table_dat_dispatch(&dir.path().join(TABLE_CONTROL_FILE)).unwrap()
        else {
            panic!("expected plain table");
        };
        let asdm_schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "DATA",
            PrimitiveType::Complex32,
            Some(2),
        )])
        .unwrap();
        let asdm_dat = TableDatContents::from_snapshot(
            &asdm_schema,
            &RecordValue::default(),
            &HashMap::new(),
            2,
            asdm_stman::TYPE,
            &[],
            false,
        );
        dat.table_desc
            .columns
            .push(asdm_dat.table_desc.columns[0].clone());
        let mut dm = asdm_dat.column_set.data_managers[0].clone();
        dm.seq_nr = 99;
        dat.column_set.data_managers.push(dm);
        let mut col = asdm_dat.column_set.columns[0].clone();
        col.dm_seq_nr = 99;
        dat.column_set.columns.push(col);

        let snap = CompositeStorage
            .load_plain_scalar_columns(dir.path(), &dat, None)
            .unwrap();
        assert_eq!(snap.row_count, 2);
        assert_eq!(
            snap.columns.get("ID").unwrap(),
            &vec![Some(ScalarValue::Int32(5)), Some(ScalarValue::Int32(9))]
        );
        assert!(!snap.columns.contains_key("DATA"));
    }
}
