// SPDX-License-Identifier: LGPL-3.0-or-later
//! Payload-free array-cell metadata through the ordinary manager bindings.
use super::table_control::{
    ColumnDescContents, DataManagerEntry, TableLink, read_selected_ref_rows, read_table_dat,
    read_table_link,
};
use super::*;

struct Binding<'a> {
    manager: &'a DataManagerEntry,
    columns: Vec<&'a ColumnDescContents>,
    column: usize,
}

impl<'a> Binding<'a> {
    fn of(table: &'a TableDatContents, name: &str) -> Result<Self, StorageError> {
        let descriptor = table
            .table_desc
            .columns
            .iter()
            .position(|column| column.col_name == name)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!("array column '{name}' not found"))
            })?;
        if !table.table_desc.columns[descriptor].is_array {
            return Err(StorageError::FormatMismatch(format!(
                "column '{name}' is not an array column"
            )));
        }
        let sequence = table
            .column_set
            .columns
            .iter()
            .find(|column| column.original_name == name)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "array column '{name}' missing ColumnSet binding"
                ))
            })?
            .dm_seq_nr;
        let manager = table
            .column_set
            .data_managers
            .iter()
            .find(|manager| manager.seq_nr == sequence)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "array column '{name}' missing data manager {sequence}"
                ))
            })?;
        let bindings = table
            .column_set
            .columns
            .iter()
            .filter(|binding| binding.dm_seq_nr == sequence)
            .collect::<Vec<_>>();
        let column = bindings
            .iter()
            .position(|binding| binding.original_name == name)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "array column '{name}' missing data-manager column binding"
                ))
            })?;
        let columns = bindings
            .into_iter()
            .map(|binding| {
                table
                    .table_desc
                    .columns
                    .iter()
                    .find(|column| column.col_name == binding.original_name)
                    .ok_or_else(|| {
                        StorageError::FormatMismatch(format!(
                            "array binding '{}' has no descriptor",
                            binding.original_name
                        ))
                    })
            })
            .collect::<Result<Vec<_>, _>>()?;
        Ok(Self {
            manager,
            columns,
            column,
        })
    }
}

fn standard_array_binding<'a>(
    table: &'a TableDatContents,
    column: &str,
) -> Result<Binding<'a>, StorageError> {
    if table.uses_multifile() {
        return Err(StorageError::FormatMismatch(
            "shape-checked StandardStMan reads require separate managers".into(),
        ));
    }
    let binding = Binding::of(table, column)?;
    if binding.manager.type_name != "StandardStMan" {
        return Err(StorageError::FormatMismatch(format!(
            "column '{column}' is not stored in StandardStMan"
        )));
    }
    Ok(binding)
}

impl CompositeStorage {
    pub(crate) fn standard_array_workspace_bytes(
        &self,
        table_path: &Path,
        table: &TableDatContents,
        column: &str,
    ) -> Result<usize, StorageError> {
        let binding = standard_array_binding(table, column)?;
        let data = table_path.join(format!(
            "{TABLE_DATA_FILE_PREFIX}{}",
            binding.manager.seq_nr
        ));
        let columns = binding.columns.len();
        // Binding temporarily owns two arrays of descriptor references.
        let references = columns.saturating_mul(2 * size_of::<usize>());
        Ok(
            standard_stman::selected_array_workspace_bytes(&data, binding.manager.data.len())?
                .saturating_add(references),
        )
    }

    pub(crate) fn standard_array_write_workspace_bytes(
        &self,
        table_path: &Path,
        table: &TableDatContents,
        column: &str,
        selected_rows: usize,
    ) -> Result<Option<usize>, StorageError> {
        if table.uses_multifile() {
            return Ok(None);
        }
        let binding = standard_array_binding(table, column)?;
        // The selected save's sparse array path also requires every other
        // descriptor in the manager to be an ordinary column.
        if binding
            .columns
            .iter()
            .any(|descriptor| descriptor.is_record())
        {
            return Ok(None);
        }
        let data = table_path.join(format!(
            "{TABLE_DATA_FILE_PREFIX}{}",
            binding.manager.seq_nr
        ));
        if !standard_stman::supports_sparse_array_update(&data, binding.columns[binding.column])? {
            return Ok(None);
        }
        let fixed = self.standard_array_workspace_bytes(table_path, table, column)?;
        Ok(Some(fixed.saturating_add(selected_rows.saturating_mul(
            standard_stman::ARRAY_UPDATE_BYTES_PER_CELL,
        ))))
    }

    pub(crate) fn standard_string_bucket_bytes(
        &self,
        table_path: &Path,
        table: &TableDatContents,
        column: &str,
    ) -> Option<usize> {
        let dm_seq_nr = table
            .column_set
            .columns
            .iter()
            .find(|entry| entry.original_name == column)?
            .dm_seq_nr;
        let manager = table
            .column_set
            .data_managers
            .iter()
            .find(|dm| dm.seq_nr == dm_seq_nr)?;
        if manager.type_name != "StandardStMan" {
            return None;
        }
        if let Some(bytes) = table.standard.string_bucket_bytes(dm_seq_nr) {
            return Some(bytes);
        }
        if table.uses_multifile() {
            return None;
        }
        let data_path = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{dm_seq_nr}"));
        standard_stman::string_bucket_bytes_from_file(&data_path)
    }

    pub(crate) fn standard_array_cells_with_shape(
        &self,
        table_path: &Path,
        table: &TableDatContents,
        column: &str,
        rows: &[usize],
        shape: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, StorageError> {
        let binding = standard_array_binding(table, column)?;
        let data = table_path.join(format!(
            "{TABLE_DATA_FILE_PREFIX}{}",
            binding.manager.seq_nr
        ));
        standard_stman::read_ssm_array_rows_with_shape(
            &data,
            &binding.manager.data,
            &binding.columns,
            binding.column,
            rows,
            shape,
        )?
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "shape-checked StandardStMan array reads are unavailable for '{column}'"
            ))
        })
    }

    pub(crate) fn plain_array_cell_shapes_uncached(
        &self,
        table_path: &Path,
        metadata: &RetainedTableReadMetadata,
        column: &str,
        rows: &[usize],
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        if rows.is_empty() {
            return Ok(Vec::new());
        }
        let mut binding = Binding::of(&metadata.table_dat, column)?;
        let keywords = &binding.columns[binding.column].keywords;
        if binding.manager.type_name == "CompressFloat" {
            let stored = super::virtual_compress::compressed_float_column(keywords, column)?;
            binding = Binding::of(&metadata.table_dat, &stored)?;
        } else if binding.manager.type_name.starts_with("ScaledArrayEngine") {
            let stored = super::virtual_scaled_array::scaled_array_stored_column(keywords, column)?;
            binding = Binding::of(&metadata.table_dat, &stored)?;
        }
        let manager = binding.manager;
        match manager.type_name.as_str() {
            "ForwardColumnEngine" => {
                let forwarded = binding.columns[binding.column];
                let origin = super::virtual_forward::get_forward_table_name(
                    &forwarded.keywords,
                    &forwarded.col_name,
                )?;
                let path = add_directory_for_link(&origin, table_path);
                let layout = read_table_dat_dispatch(&path.join(TABLE_CONTROL_FILE))?;
                self.load_array_shapes_in_layout(&path, layout, &forwarded.col_name, rows)
            }
            "StManAipsIO" => {
                let data = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", manager.seq_nr));
                let descriptors = binding
                    .columns
                    .iter()
                    .map(|column| (*column).clone())
                    .collect::<Vec<_>>();
                stman_aipsio::read_stman_array_column_shapes(
                    &data,
                    &descriptors,
                    binding.column,
                    rows,
                    ByteOrder::BigEndian,
                )?
                .ok_or_else(|| {
                    StorageError::FormatMismatch(format!(
                        "metadata-only StManAipsIO shapes unavailable for '{column}'"
                    ))
                })
            }
            "IncrementalStMan" => {
                let data = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", manager.seq_nr));
                incremental_stman::read_ism_array_column_shapes(
                    &data,
                    &binding.columns,
                    binding.column,
                    rows,
                )?
                .ok_or_else(|| {
                    StorageError::FormatMismatch(format!(
                        "metadata-only ISM shapes unavailable for '{column}'"
                    ))
                })
            }
            "StandardStMan" => {
                let data = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", manager.seq_nr));
                standard_stman::read_ssm_array_column_shapes(
                    &data,
                    &manager.data,
                    &binding.columns,
                    binding.column,
                    rows,
                )?
                .ok_or_else(|| {
                    StorageError::FormatMismatch(format!(
                        "metadata-only shapes unavailable for SSM column '{column}'"
                    ))
                })
            }
            "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {
                metadata.tiled.array_shapes(
                    manager.seq_nr,
                    &binding.columns,
                    &metadata.table_dat.table_desc,
                    binding.column,
                    rows,
                )
            }
            asdm_stman::TYPE => metadata.table_dat.asdm.get(manager.seq_nr)?.shapes(
                metadata
                    .table_dat
                    .asdm_column(binding.columns[binding.column])?,
                rows,
            ),
            "ForwardColumnIndexedRowEngine" => {
                self.indexed_forward_array_shapes(table_path, metadata, &binding, rows)
            }
            "VirtualTaQLColumn" => Err(StorageError::ArrayShapeUnavailable(
                manager.type_name.clone(),
            )),
            other => Err(StorageError::UnsupportedDataManager(format!(
                "metadata-only array shapes for {other}"
            ))),
        }
    }

    fn indexed_forward_array_shapes(
        &self,
        table_path: &Path,
        metadata: &RetainedTableReadMetadata,
        binding: &Binding<'_>,
        rows: &[usize],
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let unavailable = || StorageError::ArrayShapeUnavailable(binding.manager.type_name.clone());
        let table = &metadata.table_dat;
        let forwarded = binding.columns[binding.column];
        let row_column = super::virtual_forward::indexed_row_column_name(
            Some(&table.table_desc.table_keywords),
            &table.table_desc.columns,
            forwarded,
            binding.manager.seq_nr,
        )?;
        if column_is_virtual(table, row_column) {
            return Err(unavailable());
        }

        let origin = super::virtual_forward::indexed_forward_table_name(forwarded)?;
        let path = add_directory_for_link(&origin, table_path);
        let indices = self.load_plain_scalar_column_rows_in_layout(
            table_path, table, row_column, rows, None, true,
        )?;
        let mapped: Vec<_> = indices
            .iter()
            .zip(rows)
            .map(|(index, &row)| {
                index
                    .as_ref()
                    .and_then(super::virtual_forward::indexed_row)
                    .unwrap_or(row)
            })
            .collect();
        let backing = path.join(TABLE_CONTROL_FILE);
        match read_table_link(&backing)? {
            TableLink::Plain => self.direct_indexed_shapes(
                &path,
                read_table_dat(&backing)?,
                &forwarded.col_name,
                mapped.into_iter().map(Some),
                unavailable,
            ),
            TableLink::Reference { .. } => self.direct_reference_indexed_shapes(
                &path,
                &forwarded.col_name,
                &mapped,
                unavailable,
            ),
            TableLink::Concatenation => {
                self.indexed_concat_shapes(&path, &forwarded.col_name, &mapped, unavailable)
            }
        }
    }

    fn indexed_concat_shapes(
        &self,
        path: &Path,
        column: &str,
        rows: &[usize],
        unavailable: impl Fn() -> StorageError,
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let TableDatResult::Concat(concat) =
            read_table_dat_dispatch(&path.join(TABLE_CONTROL_FILE))?
        else {
            return Err(unavailable());
        };
        // Like ConcatTable::openTables, use live leaf lengths, not the saved
        // concat count. Only the current ancestry is cyclic: siblings may
        // legitimately reference the same table more than once.
        let mut stack = vec![(
            path.to_owned(),
            fs::canonicalize(path)?,
            concat.table_paths.into_iter(),
        )];
        self.load_member_rows(
            rows,
            || loop {
                let Some((base, _, members)) = stack.last_mut() else {
                    return Ok(None);
                };
                let Some(name) = members.next() else {
                    stack.pop();
                    continue;
                };
                let member = add_directory_for_link(&name, base);
                let control = member.join(TABLE_CONTROL_FILE);
                match read_table_link(&control)? {
                    TableLink::Plain => {
                        let table = read_table_dat(&control)?;
                        let count = table.effective_row_count(&member, None) as usize;
                        return Ok(Some(((member, Some(table)), count)));
                    }
                    // The saved reference length remains fixed when its parent grows.
                    TableLink::Reference { row_count, .. } => {
                        let count = usize::try_from(row_count).map_err(|_| {
                            StorageError::FormatMismatch(
                                "reference row count does not fit usize".into(),
                            )
                        })?;
                        return Ok(Some(((member, None), count)));
                    }
                    TableLink::Concatenation => {
                        let child = fs::canonicalize(&member)?;
                        if stack.iter().any(|(_, ancestor, _)| ancestor == &child) {
                            return Err(StorageError::FormatMismatch(
                                "cyclic concatenation".into(),
                            ));
                        }
                        let TableDatResult::Concat(nested) = read_table_dat_dispatch(&control)?
                        else {
                            return Err(unavailable());
                        };
                        stack.push((member, child, nested.table_paths.into_iter()));
                    }
                }
            },
            |(member, plain), selected| {
                if let Some(table) = plain {
                    self.direct_indexed_shapes(
                        &member,
                        table,
                        column,
                        selected.iter().copied().map(Some),
                        &unavailable,
                    )
                } else {
                    self.direct_reference_indexed_shapes(&member, column, selected, &unavailable)
                }
            },
        )
    }

    fn direct_reference_indexed_shapes(
        &self,
        path: &Path,
        column: &str,
        rows: &[usize],
        unavailable: impl FnOnce() -> StorageError,
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let Some(selected) = read_selected_ref_rows(&path.join(TABLE_CONTROL_FILE), column, rows)?
        else {
            return Ok(vec![None; rows.len()]);
        };
        let parent = add_directory_for_link(&selected.parent_relative_path, path);
        if !matches!(
            read_table_link(&parent.join(TABLE_CONTROL_FILE))?,
            TableLink::Plain
        ) {
            return Err(unavailable());
        }
        self.direct_indexed_shapes(
            &parent,
            read_table_dat(&parent.join(TABLE_CONTROL_FILE))?,
            &selected.parent_column,
            selected.rows.into_iter(),
            unavailable,
        )
    }

    fn direct_indexed_shapes(
        &self,
        path: &Path,
        mut origin: TableDatContents,
        column: &str,
        mapped: impl ExactSizeIterator<Item = Option<usize>>,
        unavailable: impl FnOnce() -> StorageError,
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let mut path = path.to_path_buf();
        let mut seen = HashSet::new();
        let mut origin_rows = usize::MAX;
        let mut shapes = vec![None; mapped.len()];
        loop {
            if !origin
                .table_desc
                .columns
                .iter()
                .any(|descriptor| descriptor.col_name == column)
            {
                return Ok(shapes);
            }
            origin_rows = origin_rows.min(origin.effective_row_count(&path, None) as usize);
            let source = Binding::of(&origin, column)?;
            match source.manager.type_name.as_str() {
                "ForwardColumnEngine" => {
                    if !seen.insert(fs::canonicalize(&path)?) {
                        return Err(unavailable());
                    }
                    let forwarded = source.columns[source.column];
                    let target = super::virtual_forward::get_forward_table_name(
                        &forwarded.keywords,
                        &forwarded.col_name,
                    )?;
                    path = add_directory_for_link(&target, &path);
                    let control = path.join(TABLE_CONTROL_FILE);
                    let TableLink::Plain = read_table_link(&control)? else {
                        return Err(unavailable());
                    };
                    origin = read_table_dat(&control)?;
                }
                "ForwardColumnIndexedRowEngine" => return Err(unavailable()),
                _ => break,
            }
        }
        let (slots, mapped_rows): (Vec<_>, Vec<_>) = mapped
            .enumerate()
            .filter_map(|(slot, row)| row.filter(|&row| row < origin_rows).map(|row| (slot, row)))
            .unzip();
        if !mapped_rows.is_empty() {
            let origin = RetainedTableReadMetadata::open(&path, origin)?;
            let selected =
                self.plain_array_cell_shapes_uncached(&path, &origin, column, &mapped_rows)?;
            for (slot, shape) in slots.into_iter().zip(selected) {
                shapes[slot] = shape;
            }
        }
        Ok(shapes)
    }

    pub(crate) fn plain_array_cell_is_defined_uncached(
        &self,
        table: &TableDatContents,
        metadata: &TiledReadMetadata,
        column: &str,
        row: usize,
    ) -> Result<bool, StorageError> {
        let binding = Binding::of(table, column)?;
        if binding.manager.type_name == asdm_stman::TYPE {
            let column = table.asdm_column(binding.columns[binding.column])?;
            return Ok(table
                .asdm
                .get(binding.manager.seq_nr)?
                .shapes(column, &[row])?[0]
                .is_some());
        }
        if binding.manager.type_name != "TiledShapeStMan" {
            return Err(StorageError::FormatMismatch(format!(
                "metadata-only array-cell definedness for column '{column}' requires TiledShapeStMan, found {}",
                binding.manager.type_name
            )));
        }
        metadata.shape_cell_is_defined(binding.manager.seq_nr, binding.column, row)
    }
}
