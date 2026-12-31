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
        let binding = Binding::of(table, column)?;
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
        let references = binding.columns.len().saturating_mul(2 * size_of::<usize>());
        let fixed =
            standard_stman::selected_array_workspace_bytes(&data, binding.manager.data.len())?
                .saturating_add(references);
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
        self.bound_array_shapes(table_path, metadata, binding, rows, &HashSet::new())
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
        self.bound_array_shapes(table_path, metadata, binding, rows, &HashSet::new())
    }

    fn bound_array_shapes(
        &self,
        table_path: &Path,
        metadata: &RetainedTableReadMetadata,
        binding: Binding<'_>,
        rows: &[usize],
        ancestors: &HashSet<PathBuf>,
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        // A manager can decline a shape probe for a valid layout (e.g. SSM
        // string arrays). Only ordinary cell reads may then load the value.
        let manager = binding.manager;
        let mut shapes = match manager.type_name.as_str() {
            "ForwardColumnEngine" => {
                let mut seen = ancestors.clone();
                check_forward_path(&mut seen, table_path)?;
                let forwarded = binding.columns[binding.column];
                let origin = super::virtual_forward::get_forward_table_name(
                    &forwarded.keywords,
                    &forwarded.col_name,
                )?;
                let path = add_directory_for_link(&origin, table_path);
                self.forwarded_shapes(path, None, &forwarded.col_name, rows, &seen)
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
                .ok_or_else(|| StorageError::ArrayShapeUnavailable(manager.type_name.clone()))
            }
            "IncrementalStMan" => {
                let data = table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", manager.seq_nr));
                incremental_stman::read_ism_array_column_shapes(
                    &data,
                    &binding.columns,
                    binding.column,
                    rows,
                )?
                .ok_or_else(|| StorageError::ArrayShapeUnavailable(manager.type_name.clone()))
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
                .ok_or_else(|| StorageError::ArrayShapeUnavailable(manager.type_name.clone()))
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
                self.indexed_forward_array_shapes(table_path, metadata, &binding, rows, ancestors)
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
        ancestors: &HashSet<PathBuf>,
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let mut seen = ancestors.clone();
        check_forward_path(&mut seen, table_path)?;
        let (path, mapped) = self.indexed_rows(table_path, &metadata.table_dat, binding, rows)?;
        self.forwarded_shapes(
            path,
            None,
            &binding.columns[binding.column].col_name,
            &mapped,
            &seen,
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
            let count = usize::try_from(table.effective_row_count(&path, None)).map_err(|_| {
                StorageError::FormatMismatch("table row count does not fit usize".into())
            })?;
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
                    let binding = Binding::shape_source(&metadata.table_dat, &column)?;
                    let selected =
                        self.bound_array_shapes(&path, &metadata, binding, &rows, &seen)?;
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
                        let count = usize::try_from(table.effective_row_count(&member, None))
                            .map_err(|_| {
                                StorageError::FormatMismatch(
                                    "table row count does not fit usize".into(),
                                )
                            })?;
                        let mut leaf_ancestors = ancestors.clone();
                        for (_, ancestor, _) in &stack {
                            leaf_ancestors.insert(ancestor.clone());
                        }
                        return Ok(Some(((member, Some(table), leaf_ancestors), count)));
                    }
                    // The saved reference length remains fixed when its parent grows.
                    TableLink::Reference { row_count, .. } => {
                        let count = usize::try_from(row_count).map_err(|_| {
                            StorageError::FormatMismatch(
                                "reference row count does not fit usize".into(),
                            )
                        })?;
                        let mut leaf_ancestors = ancestors.clone();
                        for (_, ancestor, _) in &stack {
                            leaf_ancestors.insert(ancestor.clone());
                        }
                        return Ok(Some(((member, None, leaf_ancestors), count)));
                    }
                    TableLink::Concatenation => {
                        let child = fs::canonicalize(&member)?;
                        if ancestors.contains(&child)
                            || stack.iter().any(|(_, ancestor, _)| ancestor == &child)
                            || ancestors.len().saturating_add(stack.len()) >= MAX_FORWARD_DEPTH
                        {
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
            |(member, plain, leaf_ancestors), selected| {
                self.forwarded_shapes(member, plain, column, selected, &leaf_ancestors)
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
        // BaseMappedArrayEngine delegates definedness to the stored cell.
        // An empty array has a shape and is still defined.
        let shapes = self.bound_array_shapes(path, metadata, binding, &[row], &HashSet::new())?;
        Ok(shapes.first().is_some_and(Option::is_some))
    }
}

const MAX_FORWARD_DEPTH: usize = 64;

fn check_forward_path(seen: &mut HashSet<PathBuf>, path: &Path) -> Result<(), StorageError> {
    if seen.len() >= MAX_FORWARD_DEPTH || !seen.insert(fs::canonicalize(path)?) {
        return Err(StorageError::FormatMismatch(
            "cyclic array forwarding".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use casa_core::PrimitiveType;
    use ndarray::ArrayD;

    use super::*;
    use crate::schema::{ColumnSchema, TableSchema};
    use crate::storage::table_control::{
        ColumnDescContents, ColumnSetContents, DataManagerEntry, PlainColumnEntry,
        TableDescContents, write_table_dat,
    };
    use crate::table::{DataManagerKind, Table, TableOptions};

    #[test]
    fn standard_array_write_workspace_returns_none_for_tiled_column() {
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "DATA",
            PrimitiveType::Float32,
            Some(2),
        )])
        .unwrap();
        let table = TableDatContents::from_snapshot(
            &schema,
            &RecordValue::default(),
            &HashMap::new(),
            4,
            "TiledShapeStMan",
            &[],
            true,
        );
        let bytes = CompositeStorage
            .standard_array_write_workspace_bytes(Path::new("/nonexistent"), &table, "DATA", 2)
            .expect("tiled manager must cleanly return None");
        assert!(bytes.is_none());
    }

    #[test]
    fn plain_array_cell_is_defined_validates_tiled_shape_and_scaled_complex_layout() {
        let dir = tempfile::tempdir().unwrap();
        let table_path = dir.path().join("tiled_defined_scaled");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "STORED",
            PrimitiveType::Int16,
            Some(2),
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        // Leading stored dimension is 3 (not 2), valid for STORED itself
        // but invalid for a ScaledComplexData wrapper.
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "STORED",
                Value::Array(ArrayValue::Int16(
                    ArrayD::from_shape_vec(vec![3, 4], vec![1i16; 12]).unwrap(),
                )),
            )]))
            .unwrap();
        table
            .save(
                TableOptions::new(&table_path).with_data_manager(DataManagerKind::TiledShapeStMan),
            )
            .unwrap();

        let TableDatResult::Plain(mut table_dat) =
            read_table_dat_dispatch(&table_path.join(TABLE_CONTROL_FILE)).unwrap()
        else {
            panic!("expected plain table");
        };
        let next_seq = table_dat.column_set.seq_count;
        table_dat.column_set.seq_count += 1;
        let mut virt = ColumnDescContents::from_column_schema(&ColumnSchema::array_variable(
            "COMPLEX_VIEW",
            PrimitiveType::Complex32,
            Some(1),
        ));
        virt.data_manager_type = "ScaledComplexData<Complex,Short>".into();
        virt.data_manager_group = "SCD".into();
        virt.keywords.push(RecordField::new(
            "_BaseMappedArrayEngine_Name",
            Value::Scalar(ScalarValue::String("STORED".into())),
        ));
        table_dat.table_desc.columns.push(virt);
        table_dat.column_set.data_managers.push(DataManagerEntry {
            type_name: "ScaledComplexData<Complex,Short>".into(),
            seq_nr: next_seq,
            data: Vec::new(),
        });
        table_dat.column_set.columns.push(PlainColumnEntry {
            original_name: "COMPLEX_VIEW".into(),
            dm_seq_nr: next_seq,
            is_array: true,
        });
        write_table_dat(&table_path.join(TABLE_CONTROL_FILE), &table_dat).unwrap();

        let metadata = RetainedTableReadMetadata::open(&table_path, table_dat).unwrap();
        assert!(
            CompositeStorage
                .plain_array_cell_is_defined_uncached(&table_path, &metadata, "STORED", 0)
                .expect("STORED row 0 definedness must succeed")
        );
        assert!(
            !CompositeStorage
                .plain_array_cell_is_defined_uncached(&table_path, &metadata, "STORED", 1)
                .expect("unmapped STORED row 1 must report undefined")
        );
        let err = CompositeStorage
            .plain_array_cell_is_defined_uncached(&table_path, &metadata, "COMPLEX_VIEW", 0)
            .expect_err("ScaledComplexData over [3, 4] TiledShapeStMan must fail shape validation");
        assert!(err.to_string().contains("first dimension must be 2"));
    }

    #[test]
    fn cyclic_scaled_and_forward_shapes_error_without_stack_overflow() {
        let dir = tempfile::tempdir().unwrap();
        let tab_a = dir.path().join("tab_a");
        let tab_b = dir.path().join("tab_b");
        fs::create_dir_all(&tab_a).unwrap();
        fs::create_dir_all(&tab_b).unwrap();

        let write_cycle_table =
            |path: &Path, target_rel: &str, virt_name: &str, fwd_name: &str| {
                let mut virt = ColumnDescContents::from_column_schema(
                    &ColumnSchema::array_variable(virt_name, PrimitiveType::Float32, Some(1)),
                );
                virt.data_manager_type = "ScaledArrayEngine<float,Int>".into();
                virt.data_manager_group = "SC".into();
                virt.keywords.push(RecordField::new(
                    "_BaseMappedArrayEngine_Name",
                    Value::Scalar(ScalarValue::String(fwd_name.into())),
                ));
                let mut fwd = ColumnDescContents::from_column_schema(
                    &ColumnSchema::array_variable(fwd_name, PrimitiveType::Int32, Some(1)),
                );
                fwd.data_manager_type = "ForwardColumnEngine".into();
                fwd.data_manager_group = "FWD".into();
                fwd.keywords.push(RecordField::new(
                    "_ForwardColumn_TableName",
                    Value::Scalar(ScalarValue::String(target_rel.into())),
                ));
                let dat = TableDatContents {
                    nrrow: 1,
                    big_endian: true,
                    table_desc: TableDescContents {
                        name: String::new(),
                        version: String::new(),
                        comment: String::new(),
                        table_keywords: RecordValue::default(),
                        private_keywords: RecordValue::default(),
                        columns: vec![virt, fwd],
                    },
                    column_set: ColumnSetContents {
                        nrrow: 1,
                        storage: None,
                        seq_count: 2,
                        data_managers: vec![
                            DataManagerEntry {
                                type_name: "ScaledArrayEngine<float,Int>".into(),
                                seq_nr: 0,
                                data: Vec::new(),
                            },
                            DataManagerEntry {
                                type_name: "ForwardColumnEngine".into(),
                                seq_nr: 1,
                                data: Vec::new(),
                            },
                        ],
                        columns: vec![
                            PlainColumnEntry {
                                original_name: virt_name.into(),
                                dm_seq_nr: 0,
                                is_array: true,
                            },
                            PlainColumnEntry {
                                original_name: fwd_name.into(),
                                dm_seq_nr: 1,
                                is_array: true,
                            },
                        ],
                    },
                    names_on_file: HashMap::new(),
                    asdm: Default::default(),
                    standard: Default::default(),
                    incremental: Default::default(),
                };
                write_table_dat(&path.join(TABLE_CONTROL_FILE), &dat).unwrap();
                dat
            };

        let dat_a = write_cycle_table(&tab_a, "./tab_b", "COL_A", "COL_B");
        let _dat_b = write_cycle_table(&tab_b, "./tab_a", "COL_B", "COL_A");

        let metadata = RetainedTableReadMetadata::open(&tab_a, dat_a).unwrap();
        let err = CompositeStorage
            .plain_array_cell_shapes_uncached(&tab_a, &metadata, "COL_A", &[0])
            .expect_err("wrapper+forward cycle must return FormatMismatch");
        assert!(
            err.to_string().contains("cyclic array forwarding"),
            "unexpected error: {err}"
        );
    }
}
