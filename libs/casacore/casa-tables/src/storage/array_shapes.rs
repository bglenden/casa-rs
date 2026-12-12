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
    component_axes: usize,
}

impl<'a> Binding<'a> {
    fn shape_source(table: &'a TableDatContents, column: &str) -> Result<Self, StorageError> {
        let mut binding = Self::of(table, column)?;
        let mut component_axes = 0;
        for _ in 0..table.table_desc.columns.len() {
            let desc = binding.columns[binding.column];
            let stored = match binding.manager.type_name.as_str() {
                virtual_mapped_array::MAPPED_VISIBILITY => {
                    virtual_mapped_array::backing_column(desc, &table.table_desc.columns)?
                        .to_owned()
                }
                name if name.starts_with("BitFlagsEngine") => {
                    virtual_bitflags::stored_column(&desc.keywords, &desc.col_name)?
                }
                "CompressFloat" | "CompressComplex" | "CompressComplexSD" => {
                    virtual_compress::compressed_array_column(&desc.keywords, &desc.col_name)?
                }
                name if name.starts_with("ScaledArrayEngine")
                    || name.starts_with("ScaledComplexData") =>
                {
                    component_axes += usize::from(name.starts_with("ScaledComplexData"));
                    virtual_scaled_array::scaled_array_stored_column(
                        &desc.keywords,
                        &desc.col_name,
                    )?
                }
                _ => {
                    binding.component_axes = component_axes;
                    return Ok(binding);
                }
            };
            binding = Self::of(table, &stored)?;
        }
        Err(StorageError::FormatMismatch(format!(
            "cyclic array mapping for '{column}'"
        )))
    }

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
            component_axes: 0,
        })
    }
}

fn checked_array_binding<'a>(
    table: &'a TableDatContents,
    column: &str,
) -> Result<Binding<'a>, StorageError> {
    if table.uses_multifile() {
        return Err(StorageError::FormatMismatch(
            "shape-checked array reads require separate managers".into(),
        ));
    }
    let binding = Binding::of(table, column)?;
    if !matches!(
        binding.manager.type_name.as_str(),
        "StandardStMan" | "IncrementalStMan" | "StManAipsIO"
    ) {
        return Err(StorageError::FormatMismatch(format!(
            "column '{column}' requires StandardStMan, IncrementalStMan or StManAipsIO"
        )));
    }
    Ok(binding)
}

impl CompositeStorage {
    pub(crate) fn checked_array_workspace_bytes(
        &self,
        table_path: &Path,
        table: &TableDatContents,
        column: &str,
    ) -> Result<usize, StorageError> {
        let binding = checked_array_binding(table, column)?;
        let data = table_path.join(format!(
            "{TABLE_DATA_FILE_PREFIX}{}",
            binding.manager.seq_nr
        ));
        let columns = binding.columns.len();
        // Binding temporarily owns two arrays of descriptor references.
        let references = columns.saturating_mul(2 * size_of::<usize>());
        if binding.manager.type_name != "StandardStMan" {
            // Same fixed reader allowance as SSM (buffered array file, AipsIO
            // header and paths). The index and bucket are probed in place.
            return Ok(references.saturating_add(64 << 10));
        }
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
        let binding = checked_array_binding(table, column)?;
        if binding.manager.type_name != "StandardStMan" {
            return Ok(None);
        }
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
        let fixed = self.checked_array_workspace_bytes(table_path, table, column)?;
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

    pub(crate) fn checked_array_cells_with_shape(
        &self,
        table_path: &Path,
        table: &TableDatContents,
        column: &str,
        rows: &[usize],
        shape: &[usize],
    ) -> Result<Vec<Option<ArrayValue>>, StorageError> {
        let binding = checked_array_binding(table, column)?;
        let data = table_path.join(format!(
            "{TABLE_DATA_FILE_PREFIX}{}",
            binding.manager.seq_nr
        ));
        if binding.manager.type_name == "StManAipsIO" {
            return stman_aipsio::read_stman_array_rows_with_shape(
                &data,
                &binding.columns,
                binding.column,
                rows,
                shape,
            );
        }
        if binding.manager.type_name == "IncrementalStMan" {
            return incremental_stman::read_ism_array_rows_with_shape(
                &data,
                binding.columns[binding.column],
                binding.column,
                rows,
                shape,
            );
        }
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
                "shape-checked StandardStMan or IncrementalStMan array reads are unavailable for '{column}'"
            ))
        })
    }

    /// Probe the layout header before choosing a reader. A saved reference
    /// can contain millions of row numbers even for a one-cell inspection.
    pub(crate) fn load_array_shapes_for_projection(
        &self,
        table_path: &Path,
        column: &str,
        rows: &[usize],
    ) -> Result<Option<Vec<Option<Vec<usize>>>>, StorageError> {
        if matches!(
            read_table_link(&table_path.join(TABLE_CONTROL_FILE))?,
            TableLink::Plain
        ) {
            return Ok(None);
        }
        self.forwarded_shapes(table_path.to_owned(), None, column, rows, &HashSet::new())
            .map(Some)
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
        let binding = Binding::shape_source(&metadata.table_dat, column)?;
        self.bound_array_shapes(table_path, metadata, binding, rows)
    }

    /// TaQL operands may pass through shape-preserving mappings, but a
    /// computed backing must not restart inference with an empty cycle guard.
    pub(super) fn stored_operand_shapes(
        &self,
        table_path: &Path,
        metadata: &RetainedTableReadMetadata,
        column: &str,
        rows: &[usize],
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let binding = Binding::shape_source(&metadata.table_dat, column)?;
        if is_virtual_engine(&binding.manager.type_name) {
            return Err(StorageError::ArrayShapeUnavailable(
                binding.manager.type_name.clone(),
            ));
        }
        self.bound_array_shapes(table_path, metadata, binding, rows)
    }

    fn bound_array_shapes(
        &self,
        table_path: &Path,
        metadata: &RetainedTableReadMetadata,
        binding: Binding<'_>,
        rows: &[usize],
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let column = &binding.columns[binding.column].col_name;
        let manager = binding.manager;
        let mut shapes = match manager.type_name.as_str() {
            "ForwardColumnEngine" => {
                let forwarded = binding.columns[binding.column];
                let origin = super::virtual_forward::get_forward_table_name(
                    &forwarded.keywords,
                    &forwarded.col_name,
                )?;
                let path = add_directory_for_link(&origin, table_path);
                self.forwarded_shapes(path, None, &forwarded.col_name, rows, &HashSet::new())
            }
            "StManAipsIO" => {
                let data = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", manager.seq_nr));
                stman_aipsio::read_stman_array_column_shapes(
                    &data,
                    &binding.columns,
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
            "VirtualTaQLColumn" => super::taql_shapes::shapes(
                table_path,
                metadata,
                binding.columns[binding.column],
                rows,
            ),
            other => Err(StorageError::UnsupportedDataManager(format!(
                "metadata-only array shapes for {other}"
            ))),
        }?;
        // ScaledComplexData stores real and imaginary parts on the leading
        // axis. Only logical axes participate in transposes and content checks.
        if binding.component_axes != 0 {
            for shape in shapes.iter_mut().flatten() {
                for _ in 0..binding.component_axes {
                    virtual_scaled_array::complex_shape(shape)?;
                    shape.remove(0);
                }
            }
        }
        Ok(shapes)
    }

    fn indexed_forward_array_shapes(
        &self,
        table_path: &Path,
        metadata: &RetainedTableReadMetadata,
        binding: &Binding<'_>,
        rows: &[usize],
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let (path, mapped) = self.indexed_rows(table_path, &metadata.table_dat, binding, rows)?;
        self.forwarded_shapes(
            path,
            None,
            &binding.columns[binding.column].col_name,
            &mapped,
            &HashSet::new(),
        )
    }

    fn indexed_rows(
        &self,
        table_path: &Path,
        table: &TableDatContents,
        binding: &Binding<'_>,
        rows: &[usize],
    ) -> Result<(PathBuf, Vec<usize>), StorageError> {
        let forwarded = binding.columns[binding.column];
        let row_column = super::virtual_forward::indexed_row_column_name(
            Some(&table.table_desc.table_keywords),
            &table.table_desc.columns,
            forwarded,
            binding.manager.seq_nr,
        )?;
        let origin = super::virtual_forward::indexed_forward_table_name(forwarded)?;
        let path = add_directory_for_link(&origin, table_path);
        if let Some(manager) =
            column_manager_type(table, row_column).filter(|m| is_virtual_engine(m))
        {
            if manager == "VirtualTaQLColumn" {
                return Ok((
                    path,
                    super::taql_shapes::indexed_rows(table_path, table, row_column, rows)?,
                ));
            }
            return Err(StorageError::ArrayShapeUnavailable(
                binding.manager.type_name.clone(),
            ));
        }
        let indices = self
            .selected_stored_scalars(table_path, table, row_column, rows, true)?
            .ok_or_else(|| {
                StorageError::ArrayShapeUnavailable(binding.manager.type_name.clone())
            })?;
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
        Ok((path, mapped))
    }

    /// Compose each row map over the surviving request slots. Out-of-range
    /// indices at any intermediate table stay undefined at the destination.
    fn forwarded_shapes(
        &self,
        mut path: PathBuf,
        mut plain: Option<TableDatContents>,
        column: &str,
        rows: &[usize],
        ancestors: &HashSet<PathBuf>,
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let mut seen = ancestors.clone();
        let mut column = column.to_owned();
        let mut slots: Vec<_> = (0..rows.len()).collect();
        let mut rows = rows.to_vec();
        let mut shapes = vec![None; rows.len()];
        while !rows.is_empty() {
            let control = path.join(TABLE_CONTROL_FILE);
            let table = if let Some(table) = plain.take() {
                table
            } else {
                match read_table_link(&control)? {
                    TableLink::Plain => read_table_dat(&control)?,
                    TableLink::Reference { .. } => {
                        check_forward_path(&mut seen, &path)?;
                        let Some(reference) = read_selected_ref_rows(&control, &column, &rows)?
                        else {
                            break;
                        };
                        path = add_directory_for_link(&reference.parent_relative_path, &path);
                        column = reference.parent_column;
                        (slots, rows) = slots
                            .into_iter()
                            .zip(reference.rows)
                            .filter_map(|(slot, row)| row.map(|row| (slot, row)))
                            .unzip();
                        continue;
                    }
                    TableLink::Concatenation => {
                        check_forward_path(&mut seen, &path)?;
                        let selected = self.concat_member_shapes(&path, &column, &rows, &seen)?;
                        for (slot, shape) in slots.into_iter().zip(selected) {
                            shapes[slot] = shape;
                        }
                        break;
                    }
                }
            };
            if !table
                .table_desc
                .columns
                .iter()
                .any(|desc| desc.col_name == column)
            {
                break;
            }
            let count = table.effective_row_count(&path, None) as usize;
            if rows.iter().any(|&row| row >= count) {
                (slots, rows) = slots
                    .into_iter()
                    .zip(rows)
                    .filter(|&(_, row)| row < count)
                    .unzip();
                if rows.is_empty() {
                    break;
                }
            }
            let source = Binding::of(&table, &column)?;
            match source.manager.type_name.as_str() {
                "ForwardColumnEngine" => {
                    check_forward_path(&mut seen, &path)?;
                    let target = super::virtual_forward::get_forward_table_name(
                        &source.columns[source.column].keywords,
                        &column,
                    )?;
                    path = add_directory_for_link(&target, &path);
                }
                "ForwardColumnIndexedRowEngine" => {
                    check_forward_path(&mut seen, &path)?;
                    (path, rows) = self.indexed_rows(&path, &table, &source, &rows)?;
                }
                _ => {
                    let metadata = RetainedTableReadMetadata::open(&path, table)?;
                    let selected =
                        self.plain_array_cell_shapes_uncached(&path, &metadata, &column, &rows)?;
                    for (slot, shape) in slots.into_iter().zip(selected) {
                        shapes[slot] = shape;
                    }
                    break;
                }
            }
        }
        Ok(shapes)
    }

    fn concat_member_shapes(
        &self,
        path: &Path,
        column: &str,
        rows: &[usize],
        ancestors: &HashSet<PathBuf>,
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let TableDatResult::Concat(concat) =
            read_table_dat_dispatch(&path.join(TABLE_CONTROL_FILE))?
        else {
            return Err(StorageError::FormatMismatch(
                "expected concatenation".into(),
            ));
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
                            return Err(StorageError::FormatMismatch(
                                "expected concatenation".into(),
                            ));
                        };
                        stack.push((member, child, nested.table_paths.into_iter()));
                    }
                }
            },
            |(member, plain), selected| {
                self.forwarded_shapes(member, plain, column, selected, ancestors)
            },
        )
    }

    pub(crate) fn plain_array_cell_is_defined_uncached(
        &self,
        path: &Path,
        metadata: &RetainedTableReadMetadata,
        column: &str,
        row: usize,
    ) -> Result<bool, StorageError> {
        let binding = Binding::shape_source(&metadata.table_dat, column)?;
        if binding.manager.type_name == "TiledShapeStMan" {
            return metadata.tiled.shape_cell_is_defined(
                binding.manager.seq_nr,
                binding.column,
                row,
            );
        }
        // BaseMappedArrayEngine delegates definedness to the stored cell.
        // An empty array has a shape and is still defined.
        let shapes = self.bound_array_shapes(path, metadata, binding, &[row])?;
        Ok(shapes.first().is_some_and(Option::is_some))
    }
}

fn check_forward_path(seen: &mut HashSet<PathBuf>, path: &Path) -> Result<(), StorageError> {
    if !seen.insert(fs::canonicalize(path)?) {
        return Err(StorageError::FormatMismatch(
            "cyclic array forwarding".into(),
        ));
    }
    Ok(())
}
