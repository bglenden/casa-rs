// SPDX-License-Identifier: LGPL-3.0-or-later

use super::table_control::PlainColumnEntry;
use super::*;

impl CompositeStorage {
    pub(crate) fn load_array_column_with_row_hint(
        &self,
        table_path: &Path,
        column: &str,
        row_hint: Option<u64>,
    ) -> Result<Vec<Option<ArrayValue>>, StorageError> {
        let control_path = require_control_path(table_path)?;
        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => {
                self.load_plain_array_column(table_path, &table_dat, column, row_hint)
            }
            TableDatResult::Ref(_) | TableDatResult::Concat(_) => {
                let snapshot = self.load_with_row_hint(table_path, row_hint)?;
                array_column_from_snapshot(&snapshot, column)
            }
        }
    }

    pub(crate) fn load_array_column_rows_with_row_hint(
        &self,
        table_path: &Path,
        column: &str,
        selected_rows: &[usize],
        row_hint: Option<u64>,
    ) -> Result<Vec<Option<ArrayValue>>, StorageError> {
        self.load_array_column_rows_with_row_hint_visited(
            table_path,
            column,
            selected_rows,
            row_hint,
            &mut HashSet::new(),
        )
    }

    fn load_array_column_rows_with_row_hint_visited(
        &self,
        table_path: &Path,
        column: &str,
        selected_rows: &[usize],
        row_hint: Option<u64>,
        visited: &mut HashSet<PathBuf>,
    ) -> Result<Vec<Option<ArrayValue>>, StorageError> {
        if selected_rows.is_empty() {
            return Ok(Vec::new());
        }
        let control_path = require_control_path(table_path)?;
        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => self.load_plain_array_column_rows(
                table_path,
                &table_dat,
                column,
                selected_rows,
                row_hint,
                None,
            ),
            TableDatResult::Concat(concat) => {
                let real = enter_virtual_array_table(table_path, visited)?;
                let result =
                    self.load_concat_rows(table_path, &concat, selected_rows, |path, local| {
                        self.load_array_column_rows_with_row_hint_visited(
                            path, column, local, None, visited,
                        )
                    });
                visited.remove(&real);
                result
            }
            TableDatResult::Ref(reference) => {
                if !reference.column_names.iter().any(|name| name == column) {
                    return Ok(vec![None; selected_rows.len()]);
                }
                let real = enter_virtual_array_table(table_path, visited)?;
                let parent = add_directory_for_link(&reference.parent_relative_path, table_path);
                let result = reference.parent_rows(selected_rows).and_then(|rows| {
                    self.load_array_column_rows_with_row_hint_visited(
                        &parent,
                        reference.parent_column(column),
                        &rows,
                        None,
                        visited,
                    )
                });
                visited.remove(&real);
                result
            }
        }
    }

    pub(crate) fn load_array_column_rows_2d_channel_range_typed_with_row_hint(
        &self,
        table_path: &Path,
        column: &str,
        selected_rows: &[usize],
        channel_start: usize,
        channel_count: usize,
        _row_hint: Option<u64>,
    ) -> Result<Option<SelectedArray2DCells>, StorageError> {
        if selected_rows.is_empty() {
            return Err(StorageError::FormatMismatch(format!(
                "typed selected 2-D read for {column} requires at least one selected row"
            )));
        }
        let control_path = require_control_path(table_path)?;

        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => {
                let read_metadata =
                    TiledReadMetadata::open(table_path, &table_dat.column_set.data_managers)?;
                self.load_array_column_rows_2d_channel_range_typed_from_plain(
                    table_path,
                    &table_dat,
                    &read_metadata,
                    column,
                    selected_rows,
                    channel_start,
                    channel_count,
                )
            }
            TableDatResult::Ref(_) | TableDatResult::Concat(_) => {
                Err(StorageError::FormatMismatch(format!(
                    "typed selected 2-D channel reads require a plain table for column '{column}'"
                )))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn load_array_column_rows_2d_channel_range_typed_from_plain(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        column: &str,
        selected_rows: &[usize],
        channel_start: usize,
        channel_count: usize,
    ) -> Result<Option<SelectedArray2DCells>, StorageError> {
        let request = SelectedArray2DChannelRead {
            column,
            selected_rows,
            channel_start,
            channel_count,
        };
        self.load_plain_array_column_rows_2d_channel_range_typed(
            table_path,
            table_dat,
            read_metadata,
            request,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fill_array_column_rows_2d_channel_range_typed_from_plain(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        column: &str,
        selected_rows: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: SelectedArray2DCellsMut<'_>,
    ) -> Result<Option<SelectedArray2DShape>, StorageError> {
        let mut session = tiled_stman::TileReadSession::default();
        self.fill_array_column_rows_2d_channel_range_typed_from_plain_with_session(
            table_path,
            table_dat,
            read_metadata,
            column,
            selected_rows,
            channel_start,
            channel_count,
            destination,
            &mut session,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fill_array_column_rows_2d_channel_range_typed_from_plain_with_session(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        column: &str,
        selected_rows: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: SelectedArray2DCellsMut<'_>,
        session: &mut tiled_stman::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, StorageError> {
        let request = SelectedArray2DChannelRead {
            column,
            selected_rows,
            channel_start,
            channel_count,
        };
        self.fill_plain_array_column_rows_2d_channel_range_typed(
            table_path,
            table_dat,
            read_metadata,
            request,
            destination,
            session,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fill_array_column_rows_2d_channel_range_slice_from_plain_with_session(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        column: &str,
        selected_rows: &[usize],
        channel_start: usize,
        channel_count: usize,
        destination: tiled_stman::RowChannelSliceMut<'_>,
        session: &mut tiled_stman::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, StorageError> {
        validate_channel_range(column, channel_start, channel_count)?;
        let resolved = resolve_plain_typed_array_column(
            table_dat,
            column,
            "typed selected 2-D channel reads",
        )?;
        match selected_cells::channel_read_footprint(&resolved.dm.type_name) {
            SelectedReadFootprint::Streamed => {
                tiled_stman::fill_tiled_column_rows_2d_channel_range_slice_with_session(
                    table_path,
                    read_metadata,
                    resolved.dm,
                    &table_dat.table_desc,
                    &resolved.bound_cols,
                    resolved.desc_idx,
                    selected_rows,
                    channel_start,
                    channel_count,
                    destination,
                    session,
                )
            }
            SelectedReadFootprint::WholeCells => {
                let reader = self.whole_cell_read(table_path, table_dat, column, selected_rows);
                macro_rules! fill_slice {
                    ($slice:expr, $variant:ident) => {{
                        let mut buf = Vec::new();
                        let shape = reader.fill_2d(
                            channel_start,
                            channel_count,
                            SelectedArray2DCellsMut::$variant(&mut buf),
                        )?;
                        if shape.is_some() {
                            if buf.len() != $slice.len() {
                                return Err(StorageError::FormatMismatch(format!(
                                    "typed selected 2-D slice length {} != {} for column '{column}'",
                                    $slice.len(),
                                    buf.len()
                                )));
                            }
                            $slice.copy_from_slice(&buf);
                        }
                        Ok(shape)
                    }};
                }
                match destination {
                    tiled_stman::RowChannelSliceMut::Bool(slice) => {
                        fill_slice!(slice, RowChannelBool)
                    }
                    tiled_stman::RowChannelSliceMut::Float32(slice) => {
                        fill_slice!(slice, RowChannelFloat32)
                    }
                    tiled_stman::RowChannelSliceMut::Complex32(slice) => {
                        fill_slice!(slice, RowChannelComplex32)
                    }
                }
            }
        }
    }

    pub(crate) fn load_array_column_rows_1d_typed_with_row_hint(
        &self,
        table_path: &Path,
        column: &str,
        selected_rows: &[usize],
        _row_hint: Option<u64>,
    ) -> Result<SelectedArray1DCells, StorageError> {
        if selected_rows.is_empty() {
            return Err(StorageError::FormatMismatch(format!(
                "typed selected 1-D read for {column} requires at least one selected row"
            )));
        }
        let control_path = require_control_path(table_path)?;

        match read_table_dat_dispatch(&control_path)? {
            TableDatResult::Plain(table_dat) => {
                let read_metadata =
                    TiledReadMetadata::open(table_path, &table_dat.column_set.data_managers)?;
                self.load_array_column_rows_1d_typed_from_plain(
                    table_path,
                    &table_dat,
                    &read_metadata,
                    column,
                    selected_rows,
                )
            }
            TableDatResult::Ref(_) | TableDatResult::Concat(_) => {
                Err(StorageError::FormatMismatch(format!(
                    "typed selected 1-D reads require a plain table for column '{column}'"
                )))
            }
        }
    }

    pub(crate) fn load_array_column_rows_1d_typed_from_plain(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        column: &str,
        selected_rows: &[usize],
    ) -> Result<SelectedArray1DCells, StorageError> {
        let request = SelectedArray1DRead {
            column,
            selected_rows,
        };
        self.load_plain_array_column_rows_1d_typed(table_path, table_dat, read_metadata, request)
    }

    pub(crate) fn fill_array_column_rows_1d_typed_from_plain(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        column: &str,
        selected_rows: &[usize],
        destination: SelectedArray1DCellsMut<'_>,
    ) -> Result<SelectedArray1DShape, StorageError> {
        let mut session = tiled_stman::TileReadSession::default();
        self.fill_array_column_rows_1d_typed_from_plain_with_session(
            table_path,
            table_dat,
            read_metadata,
            column,
            selected_rows,
            destination,
            &mut session,
        )
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn fill_array_column_rows_1d_typed_from_plain_with_session(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        column: &str,
        selected_rows: &[usize],
        destination: SelectedArray1DCellsMut<'_>,
        session: &mut tiled_stman::TileReadSession,
    ) -> Result<SelectedArray1DShape, StorageError> {
        let request = SelectedArray1DRead {
            column,
            selected_rows,
        };
        self.fill_plain_array_column_rows_1d_typed(
            table_path,
            table_dat,
            read_metadata,
            request,
            destination,
            session,
        )
    }
}

const MAX_VIRTUAL_TABLE_NESTING: usize = 64;

fn enter_virtual_array_table(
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

fn validate_channel_range(
    column: &str,
    channel_start: usize,
    channel_count: usize,
) -> Result<(), StorageError> {
    if channel_start.checked_add(channel_count).is_none() {
        return Err(StorageError::FormatMismatch(format!(
            "channel range [{channel_start}..+{channel_count}) overflows usize for column '{column}'"
        )));
    }
    Ok(())
}

struct ResolvedTypedArrayColumn<'a> {
    desc_idx: usize,
    col_desc: &'a table_control::ColumnDescContents,
    dm: &'a table_control::DataManagerEntry,
    bound_cols: Vec<(usize, &'a PlainColumnEntry)>,
    target_col_idx: usize,
}

fn resolve_plain_array_binding<'a>(
    table_dat: &'a TableDatContents,
    column: &str,
) -> Result<
    (
        usize,
        &'a table_control::ColumnDescContents,
        &'a table_control::DataManagerEntry,
    ),
    StorageError,
> {
    let desc_idx = table_dat
        .table_desc
        .columns
        .iter()
        .position(|desc| desc.col_name == column)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!("array column '{column}' not found"))
        })?;
    let col_desc = &table_dat.table_desc.columns[desc_idx];
    if !col_desc.is_array {
        return Err(StorageError::FormatMismatch(format!(
            "column '{column}' is not an array column"
        )));
    }
    let dm_seq_nr = table_dat
        .column_set
        .columns
        .iter()
        .find(|entry| entry.original_name == column)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "array column '{column}' missing ColumnSet binding"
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
                "array column '{column}' missing data manager {dm_seq_nr}"
            ))
        })?;
    Ok((desc_idx, col_desc, dm))
}

fn resolve_plain_typed_array_column<'a>(
    table_dat: &'a TableDatContents,
    column: &str,
    read_kind: &str,
) -> Result<ResolvedTypedArrayColumn<'a>, StorageError> {
    let (desc_idx, col_desc, dm) = resolve_plain_array_binding(table_dat, column)?;
    if table_dat
        .column_set
        .data_managers
        .iter()
        .any(|dm| is_virtual_engine(&dm.type_name))
    {
        return Err(StorageError::FormatMismatch(format!(
            "{read_kind} do not support virtual columns in table containing '{column}'"
        )));
    }
    let bound_cols: Vec<(usize, &PlainColumnEntry)> = table_dat
        .column_set
        .columns
        .iter()
        .enumerate()
        .filter(|(_, pc)| pc.dm_seq_nr == dm.seq_nr)
        .collect();
    if let Some(&(bad_idx, entry)) = bound_cols
        .iter()
        .find(|&&(idx, _)| idx >= table_dat.table_desc.columns.len())
    {
        return Err(StorageError::FormatMismatch(format!(
            "column '{}' binding index {bad_idx} exceeds table descriptor count {}",
            entry.original_name,
            table_dat.table_desc.columns.len()
        )));
    }
    let target_col_idx = bound_cols
        .iter()
        .position(|(bound_desc_idx, _)| *bound_desc_idx == desc_idx)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "array column '{column}' missing data-manager column binding"
            ))
        })?;
    Ok(ResolvedTypedArrayColumn {
        desc_idx,
        col_desc,
        dm,
        bound_cols,
        target_col_idx,
    })
}

fn bound_column_descs<'a>(
    table_dat: &'a TableDatContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
) -> Result<Vec<&'a table_control::ColumnDescContents>, StorageError> {
    bound_cols
        .iter()
        .map(|&(idx, entry)| {
            table_dat.table_desc.columns.get(idx).ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "column '{}' binding index {idx} exceeds table descriptor count {}",
                    entry.original_name,
                    table_dat.table_desc.columns.len()
                ))
            })
        })
        .collect()
}

fn is_direct_ism_f64_1d(col_desc: &table_control::ColumnDescContents) -> bool {
    col_desc.option & 1 != 0
        && col_desc.nrdim == 1
        && col_desc.shape.len() == 1
        && col_desc.shape[0] > 0
        && col_desc.primitive_type == Some(casa_core::PrimitiveType::Float64)
}

fn plain_tiled_manager(table_dat: &TableDatContents, column: &str) -> Option<u32> {
    let entry = table_dat
        .column_set
        .columns
        .iter()
        .find(|entry| entry.original_name == column)?;
    table_dat
        .column_set
        .data_managers
        .iter()
        .find(|dm| dm.seq_nr == entry.dm_seq_nr)
        .filter(|dm| {
            matches!(
                dm.type_name.as_str(),
                "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan"
            )
        })
        .map(|dm| dm.seq_nr)
}

fn require_control_path(table_path: &Path) -> Result<PathBuf, StorageError> {
    if !table_path.exists() {
        return Err(StorageError::MissingPath(table_path.to_path_buf()));
    }
    let control_path = table_path.join(TABLE_CONTROL_FILE);
    if !control_path.exists() {
        return Err(StorageError::MissingControlFile(control_path));
    }
    Ok(control_path)
}

fn read_plain_tiled_manager(
    table_path: &Path,
    column: &str,
) -> Result<Option<(TableDatContents, u32)>, StorageError> {
    let control_path = require_control_path(table_path)?;
    let TableDatResult::Plain(table_dat) = read_table_dat_dispatch(&control_path)? else {
        return Ok(None);
    };
    Ok(plain_tiled_manager(&table_dat, column).map(|dm| (table_dat, dm)))
}

fn with_tiled_column(
    table_dat: &TableDatContents,
    column: &str,
    manager: u32,
    inspect: impl FnOnce(&[(usize, &PlainColumnEntry)], usize) -> Result<usize, StorageError>,
) -> Result<usize, StorageError> {
    let target = table_dat
        .table_desc
        .columns
        .iter()
        .position(|desc| desc.col_name == column)
        .ok_or_else(|| StorageError::FormatMismatch(format!("missing array column {column}")))?;
    let bound: Vec<_> = table_dat
        .column_set
        .columns
        .iter()
        .enumerate()
        .filter(|(_, entry)| entry.dm_seq_nr == manager)
        .collect();
    inspect(&bound, target)
}

impl CompositeStorage {
    pub(super) fn load_plain_array_column(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        column: &str,
        row_hint: Option<u64>,
    ) -> Result<Vec<Option<ArrayValue>>, StorageError> {
        let (_, col_desc, dm) = resolve_plain_array_binding(table_dat, column)?;
        if is_virtual_engine(&dm.type_name) {
            let snapshot = self.load_plain_table_filtered(table_path, table_dat, row_hint, None)?;
            return array_column_from_snapshot(&snapshot, column);
        }

        let nrrow =
            usize::try_from(table_dat.effective_row_count(table_path, row_hint)).map_err(|_| {
                StorageError::FormatMismatch("table row count does not fit usize".into())
            })?;
        let data_path = table_path.join(format!("{}{}", TABLE_DATA_FILE_PREFIX, dm.seq_nr));
        let bound_cols: Vec<(usize, &_)> = table_dat
            .column_set
            .columns
            .iter()
            .enumerate()
            .filter(|(_, pc)| pc.dm_seq_nr == dm.seq_nr)
            .collect();
        if dm.type_name == asdm_stman::TYPE {
            return table_dat
                .asdm
                .get(dm.seq_nr)?
                .read(table_dat.asdm_column(col_desc)?, 0..nrrow);
        }
        match dm.type_name.as_str() {
            "StManAipsIO" | "StandardStMan" | "IncrementalStMan" => {
                if !data_file::DataFile::is_file(&data_path) {
                    return Err(StorageError::MissingDataFile(data_path));
                }
            }
            "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {}
            other => {
                return Err(StorageError::UnsupportedDataManager(other.to_string()));
            }
        }
        let mut rows: Vec<RecordValue> = Vec::new();
        rows.try_reserve_exact(nrrow).map_err(|err| {
            StorageError::FormatMismatch(format!(
                "cannot allocate {nrrow} rows for array column '{column}': {err}"
            ))
        })?;
        rows.resize_with(nrrow, RecordValue::default);
        let mut undefined_cells: Vec<HashSet<String>> = Vec::new();
        undefined_cells.try_reserve_exact(nrrow).map_err(|err| {
            StorageError::FormatMismatch(format!(
                "cannot allocate {nrrow} undefined-cell sets for array column '{column}': {err}"
            ))
        })?;
        undefined_cells.resize_with(nrrow, HashSet::new);

        match dm.type_name.as_str() {
            "StManAipsIO" => {
                load_stman_aipsio_columns(
                    &data_path,
                    &table_dat.table_desc.columns,
                    &bound_cols,
                    &mut rows,
                    &mut undefined_cells,
                    nrrow,
                    ByteOrder::BigEndian,
                )?;
            }
            "StandardStMan" => {
                load_ssm_columns(
                    &data_path,
                    &dm.data,
                    &table_dat.table_desc.columns,
                    &bound_cols,
                    &mut rows,
                    &mut undefined_cells,
                    None,
                )?;
            }
            "IncrementalStMan" => {
                load_ism_columns(
                    &data_path,
                    &dm.data,
                    &table_dat.table_desc.columns,
                    &bound_cols,
                    &mut rows,
                    &mut undefined_cells,
                    None,
                )?;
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
                )?;
            }
            other => {
                return Err(StorageError::UnsupportedDataManager(other.to_string()));
            }
        }

        let snapshot = StorageSnapshot {
            row_count: nrrow,
            rows,
            undefined_cells,
            keywords: RecordValue::default(),
            private_keywords: RecordValue::default(),
            column_keywords: HashMap::new(),
            schema: None,
            table_info: TableInfo::default(),
            virtual_columns: HashSet::new(),
            virtual_bindings: Vec::new(),
            dm_info: Vec::new(),
            retained_read_metadata: None,
        };
        array_column_from_snapshot(&snapshot, column)
    }

    pub(crate) fn load_plain_array_column_rows(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        column: &str,
        selected_rows: &[usize],
        row_hint: Option<u64>,
        tiled: Option<&TiledReadMetadata>,
    ) -> Result<Vec<Option<ArrayValue>>, StorageError> {
        if selected_rows.is_empty() {
            return Ok(Vec::new());
        }
        if let Some(values) =
            self.load_selected_array_cells(table_path, table_dat, column, selected_rows, tiled)?
        {
            return Ok(values);
        }
        // A virtual column, or a layout its data manager cannot read row by
        // row, is read as a whole column.
        let values = self.load_plain_array_column(table_path, table_dat, column, row_hint)?;
        Ok(select_array_rows(&values, selected_rows))
    }

    /// Read the whole stored cells of `selected_rows`, row by row.
    ///
    /// `None` when only a whole-column read can serve them: a virtual column,
    /// or a layout its data manager cannot read row by row (such as an
    /// unparsed `StManAipsIO` layout).
    pub(super) fn load_selected_array_cells(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        column: &str,
        selected_rows: &[usize],
        tiled: Option<&TiledReadMetadata>,
    ) -> Result<Option<Vec<Option<ArrayValue>>>, StorageError> {
        let (desc_idx, col_desc, dm) = resolve_plain_array_binding(table_dat, column)?;
        if matches!(
            dm.type_name.as_str(),
            "CompressComplex" | "CompressComplexSD"
        ) {
            let compression = ComplexCompression::read(&col_desc.keywords, column, &dm.type_name)?;
            let cells = self.load_compressed_complex_cells(
                table_path,
                table_dat,
                &compression,
                col_desc.require_primitive_type()?,
                selected_rows,
                tiled,
            )?;
            return Ok(Some(cells));
        }
        let data_path = table_path.join(format!("{}{}", TABLE_DATA_FILE_PREFIX, dm.seq_nr));
        let bound_cols: Vec<(usize, &_)> = table_dat
            .column_set
            .columns
            .iter()
            .enumerate()
            .filter(|(_, pc)| pc.dm_seq_nr == dm.seq_nr)
            .collect();
        let target_col_idx = bound_cols
            .iter()
            .position(|(bound_desc_idx, _)| *bound_desc_idx == desc_idx)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "array column '{column}' missing data-manager column binding"
                ))
            })?;

        match dm.type_name.as_str() {
            "StManAipsIO" => read_stman_array_column_rows(
                &data_path,
                bound_cols.len(),
                target_col_idx,
                &table_dat.table_desc.columns[desc_idx],
                selected_rows,
            ),
            "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {
                tiled_stman::load_tiled_column_rows(
                    table_path,
                    dm,
                    &table_dat.table_desc,
                    &bound_cols,
                    desc_idx,
                    selected_rows,
                    tiled,
                )
                .map(Some)
            }
            "StandardStMan" => {
                let group_col_descs = bound_column_descs(table_dat, &bound_cols)?;
                read_ssm_array_column_rows(
                    &data_path,
                    &dm.data,
                    table_dat.standard.get(dm.seq_nr),
                    &group_col_descs,
                    target_col_idx,
                    selected_rows,
                )
            }
            "IncrementalStMan" => {
                let group_col_descs = bound_column_descs(table_dat, &bound_cols)?;
                read_ism_array_column_rows(
                    &data_path,
                    &group_col_descs,
                    target_col_idx,
                    selected_rows,
                )
            }
            asdm_stman::TYPE => table_dat
                .asdm
                .get(dm.seq_nr)?
                .read(
                    table_dat.asdm_column(col_desc)?,
                    selected_rows.iter().copied(),
                )
                .map(Some),
            _ => Ok(None),
        }
    }

    pub(super) fn load_compressed_complex_cells(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        compression: &ComplexCompression,
        target_type: casa_core::PrimitiveType,
        rows: &[usize],
        tiled: Option<&TiledReadMetadata>,
    ) -> Result<Vec<Option<ArrayValue>>, StorageError> {
        if column_is_virtual(table_dat, &compression.stored) {
            return Err(StorageError::FormatMismatch(
                "compressed storage must be a physical column".into(),
            ));
        }
        let cells = self.load_plain_array_column_rows(
            table_path,
            table_dat,
            &compression.stored,
            rows,
            None,
            tiled,
        )?;
        let (scales, offsets) = match &compression.scale {
            ComplexScale::Fixed { scale, offset } => (
                vec![Some(*scale); rows.len()],
                vec![Some(*offset); rows.len()],
            ),
            ComplexScale::PerRow { scale, offset, .. } => {
                let read = |column: &str| -> Result<Vec<Option<f32>>, StorageError> {
                    self.load_plain_scalar_column_rows_in_layout(
                        table_path, table_dat, column, rows, None, true,
                    )?
                    .into_iter()
                    .map(|value| match value {
                        Some(ScalarValue::Float32(value)) => Ok(Some(value)),
                        None => Ok(None),
                        Some(_) => Err(StorageError::FormatMismatch(format!(
                            "compressed scale column {column:?} is not Float32"
                        ))),
                    })
                    .collect()
                };
                (read(scale)?, read(offset)?)
            }
        };
        if scales.len() != cells.len() || offsets.len() != cells.len() {
            return Err(StorageError::FormatMismatch(format!(
                "compressed complex row count mismatch: cells={}, scales={}, offsets={}",
                cells.len(),
                scales.len(),
                offsets.len()
            )));
        }
        cells
            .into_iter()
            .zip(scales)
            .zip(offsets)
            .map(|((cell, scale), offset)| match cell {
                None => Ok(None),
                Some(value) => {
                    let (Some(scale), Some(offset)) = (scale, offset) else {
                        return Err(StorageError::FormatMismatch(
                            "compressed scale or offset cell is undefined for a defined array cell"
                                .into(),
                        ));
                    };
                    compression
                        .decode_cell(value, scale, offset, target_type)
                        .map(Some)
                }
            })
            .collect()
    }

    pub(crate) fn array_column_tile_bytes(
        &self,
        table_path: &Path,
        column: &str,
    ) -> Result<Option<usize>, StorageError> {
        let control_path = table_path.join(TABLE_CONTROL_FILE);
        if !control_path.exists() {
            return Err(StorageError::MissingControlFile(control_path));
        }
        let TableDatResult::Plain(table_dat) = read_table_dat_dispatch(&control_path)? else {
            return Ok(None);
        };
        let Some(dm_seq_nr) = plain_tiled_manager(&table_dat, column) else {
            return Ok(None);
        };
        tiled_stman::tiled_bucket_bytes(table_path, dm_seq_nr).map(Some)
    }

    pub(crate) fn array_cell_read_buffer_bytes(
        &self,
        table_path: &Path,
        column: &str,
    ) -> Result<usize, StorageError> {
        let Some((table_dat, dm)) = read_plain_tiled_manager(table_path, column)? else {
            return Ok(0);
        };
        with_tiled_column(&table_dat, column, dm, |bound, target| {
            tiled_stman::cell_read_buffer_bytes(
                table_path,
                dm,
                &table_dat.table_desc,
                bound,
                target,
            )
        })
    }

    pub(crate) fn plain_array_batch_read_buffer_bytes(
        &self,
        metadata: &RetainedTableReadMetadata,
        column: &str,
    ) -> Result<usize, StorageError> {
        let table_dat = &metadata.table_dat;
        let Some(dm) = plain_tiled_manager(table_dat, column) else {
            return Ok(0);
        };
        with_tiled_column(table_dat, column, dm, |bound, target| {
            tiled_stman::batch_read_buffer_bytes(
                &metadata.tiled,
                dm,
                &table_dat.table_desc,
                bound,
                target,
            )
        })
    }

    /// The tile shape of array column `column`'s tiled storage manager, in
    /// casacore's axis order (the cell's axes, then rows), or `None` for a
    /// column without a tiled manager.
    pub(crate) fn array_column_tile_shape(
        &self,
        table_path: &Path,
        column: &str,
    ) -> Result<Option<Vec<usize>>, StorageError> {
        let Some(dm) = self.array_column_tiled_manager(table_path, column)? else {
            return Ok(None);
        };
        tiled_stman::tiled_tile_shape(table_path, dm)
    }

    /// The sequence number of `column`'s data manager when it is a tiled
    /// one.
    pub(super) fn array_column_tiled_manager(
        &self,
        table_path: &Path,
        column: &str,
    ) -> Result<Option<u32>, StorageError> {
        Ok(read_plain_tiled_manager(table_path, column)?.map(|(_, dm)| dm))
    }

    pub(crate) fn array_column_2d_channel_tile_width(
        &self,
        table_path: &Path,
        column: &str,
    ) -> Result<Option<usize>, StorageError> {
        let control_path = require_control_path(table_path)?;
        let TableDatResult::Plain(table_dat) = read_table_dat_dispatch(&control_path)? else {
            return Ok(None);
        };
        let dm_seq_nr = table_dat
            .column_set
            .columns
            .iter()
            .find(|entry| entry.original_name == column)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "array column '{column}' missing ColumnSet binding"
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
                    "array column '{column}' missing data manager {dm_seq_nr}"
                ))
            })?;
        match dm.type_name.as_str() {
            "TiledColumnStMan" | "TiledShapeStMan" | "TiledCellStMan" | "TiledDataStMan" => {
                tiled_stman::tiled_2d_channel_tile_width(table_path, dm.seq_nr)
            }
            _ => Ok(None),
        }
    }

    pub(super) fn load_plain_array_column_rows_2d_channel_range_typed(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        request: SelectedArray2DChannelRead<'_>,
    ) -> Result<Option<SelectedArray2DCells>, StorageError> {
        let column = request.column;
        validate_channel_range(column, request.channel_start, request.channel_count)?;
        let resolved = resolve_plain_typed_array_column(
            table_dat,
            column,
            "typed selected 2-D channel reads",
        )?;
        match selected_cells::channel_read_footprint(&resolved.dm.type_name) {
            SelectedReadFootprint::Streamed => {
                tiled_stman::load_tiled_column_rows_2d_channel_range_typed(
                    table_path,
                    read_metadata,
                    resolved.dm,
                    &table_dat.table_desc,
                    &resolved.bound_cols,
                    resolved.desc_idx,
                    request.selected_rows,
                    request.channel_start,
                    request.channel_count,
                )
            }
            SelectedReadFootprint::WholeCells => self
                .whole_cell_read(table_path, table_dat, column, request.selected_rows)
                .load_2d(request.channel_start, request.channel_count),
        }
    }

    pub(super) fn fill_plain_array_column_rows_2d_channel_range_typed(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        request: SelectedArray2DChannelRead<'_>,
        destination: SelectedArray2DCellsMut<'_>,
        session: &mut tiled_stman::TileReadSession,
    ) -> Result<Option<SelectedArray2DShape>, StorageError> {
        let column = request.column;
        validate_channel_range(column, request.channel_start, request.channel_count)?;
        let resolved = resolve_plain_typed_array_column(
            table_dat,
            column,
            "typed selected 2-D channel reads",
        )?;
        match selected_cells::channel_read_footprint(&resolved.dm.type_name) {
            SelectedReadFootprint::Streamed => {
                tiled_stman::fill_tiled_column_rows_2d_channel_range_typed_with_session(
                    table_path,
                    read_metadata,
                    resolved.dm,
                    &table_dat.table_desc,
                    &resolved.bound_cols,
                    resolved.desc_idx,
                    request.selected_rows,
                    request.channel_start,
                    request.channel_count,
                    destination,
                    session,
                )
            }
            SelectedReadFootprint::WholeCells => self
                .whole_cell_read(table_path, table_dat, column, request.selected_rows)
                .fill_2d(request.channel_start, request.channel_count, destination),
        }
    }

    pub(super) fn load_plain_array_column_rows_1d_typed(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        request: SelectedArray1DRead<'_>,
    ) -> Result<SelectedArray1DCells, StorageError> {
        let column = request.column;
        let resolved =
            resolve_plain_typed_array_column(table_dat, column, "typed selected 1-D reads")?;
        match resolved.dm.type_name.as_str() {
            "IncrementalStMan" if is_direct_ism_f64_1d(resolved.col_desc) => {
                let mut values = Vec::new();
                let mut session = tiled_stman::TileReadSession::default();
                let shape = self.fill_plain_array_column_rows_1d_typed(
                    table_path,
                    table_dat,
                    read_metadata,
                    request,
                    SelectedArray1DCellsMut::Float64(&mut values),
                    &mut session,
                )?;
                Ok(SelectedArray1DCells::Float64(
                    crate::table::SelectedArray1D::new(shape.row_count, shape.axis0_count, values),
                ))
            }
            "TiledColumnStMan" | "TiledShapeStMan" => {
                if let Some(cells) = tiled_stman::load_tiled_column_rows_1d_typed(
                    table_path,
                    read_metadata,
                    resolved.dm,
                    &table_dat.table_desc,
                    &resolved.bound_cols,
                    resolved.desc_idx,
                    request.selected_rows,
                )? {
                    Ok(cells)
                } else {
                    self.whole_cell_read(table_path, table_dat, column, request.selected_rows)
                        .load_1d()
                }
            }
            // The managers `selected_cells::cell_read_footprint` reports as
            // `WholeCells`, plus non-direct-f64 IncrementalStMan 1-D columns.
            _ => self
                .whole_cell_read(table_path, table_dat, column, request.selected_rows)
                .load_1d(),
        }
    }

    pub(super) fn fill_plain_array_column_rows_1d_typed(
        &self,
        table_path: &Path,
        table_dat: &TableDatContents,
        read_metadata: &TiledReadMetadata,
        request: SelectedArray1DRead<'_>,
        mut destination: SelectedArray1DCellsMut<'_>,
        session: &mut tiled_stman::TileReadSession,
    ) -> Result<SelectedArray1DShape, StorageError> {
        let column = request.column;
        let resolved =
            resolve_plain_typed_array_column(table_dat, column, "typed selected 1-D reads")?;
        match resolved.dm.type_name.as_str() {
            "IncrementalStMan" if is_direct_ism_f64_1d(resolved.col_desc) => {
                let SelectedArray1DCellsMut::Float64(values) = destination else {
                    return Err(StorageError::FormatMismatch(format!(
                        "typed selected ISM reads for '{column}' require an f64 destination"
                    )));
                };
                let group_columns = bound_column_descs(table_dat, &resolved.bound_cols)?;
                let axis0_count = incremental_stman::fill_ism_f64_array_rows(
                    &table_path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", resolved.dm.seq_nr)),
                    &resolved.dm.data,
                    table_dat.incremental.get(resolved.dm.seq_nr),
                    &group_columns,
                    resolved.target_col_idx,
                    request.selected_rows,
                    values,
                )?;
                Ok(SelectedArray1DShape {
                    row_count: request.selected_rows.len(),
                    axis0_count,
                })
            }
            "TiledColumnStMan" | "TiledShapeStMan" => {
                if let Some(shape) = tiled_stman::fill_tiled_column_rows_1d_typed_with_session(
                    table_path,
                    read_metadata,
                    resolved.dm,
                    &table_dat.table_desc,
                    &resolved.bound_cols,
                    resolved.desc_idx,
                    request.selected_rows,
                    destination.reborrow(),
                    session,
                )? {
                    Ok(shape)
                } else {
                    self.whole_cell_read(table_path, table_dat, column, request.selected_rows)
                        .fill_1d(destination)
                }
            }
            // The managers `selected_cells::cell_read_footprint` reports as
            // `WholeCells`, plus non-direct-f64 IncrementalStMan 1-D columns.
            _ => self
                .whole_cell_read(table_path, table_dat, column, request.selected_rows)
                .fill_1d(destination),
        }
    }
}

/// Read records from the StandardStMan manager that owns `column`.
pub(crate) fn load_standard_record_rows(
    path: &Path,
    table: &TableDatContents,
    column: &str,
    rows: &[usize],
) -> Result<Vec<Option<RecordValue>>, StorageError> {
    let binding = table
        .column_set
        .columns
        .iter()
        .find(|entry| entry.original_name == column)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!("record column '{column}' has no binding"))
        })?;
    let manager = table
        .column_set
        .data_managers
        .iter()
        .find(|manager| manager.seq_nr == binding.dm_seq_nr && manager.type_name == "StandardStMan")
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!(
                "record column '{column}' has no StandardStMan manager"
            ))
        })?;
    let bound: Vec<_> = table
        .column_set
        .columns
        .iter()
        .enumerate()
        .filter(|(_, entry)| entry.dm_seq_nr == manager.seq_nr)
        .collect();
    let descriptions = bound_column_descs(table, &bound)?;
    let index = descriptions
        .iter()
        .position(|desc| desc.col_name == column)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!("record column '{column}' has no description"))
        })?;
    let file = path.join(format!("{TABLE_DATA_FILE_PREFIX}{}", manager.seq_nr));
    standard_stman::read_ssm_record_column_rows(
        &file,
        &manager.data,
        table.standard.get(manager.seq_nr),
        &descriptions,
        index,
        rows,
    )?
    .ok_or_else(|| StorageError::FormatMismatch(format!("column '{column}' has no stored records")))
}

#[cfg(test)]
mod tests {
    use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use ndarray::ArrayD;

    use super::*;
    use crate::schema::{ColumnOptions, ColumnSchema, TableSchema};
    use crate::storage::table_control::{CONTROL_FILE_READS, RefTableDatContents};
    use crate::table::{DataManagerKind, Table, TableOptions};

    #[test]
    fn cyclic_ref_table_array_row_read_errors_without_stack_overflow() {
        let dir = tempfile::tempdir().unwrap();
        let ref_dir = dir.path().join("self_ref");
        fs::create_dir_all(&ref_dir).unwrap();
        let ref_dat = RefTableDatContents {
            nrrow: 1,
            big_endian: true,
            parent_relative_path: "./self_ref".into(),
            column_name_map: vec![("DATA".into(), "DATA".into())],
            column_names: vec!["DATA".into()],
            parent_nrrow: 1,
            row_order: true,
            row_map: vec![0],
        };
        write_ref_table_dat(&ref_dir.join(TABLE_CONTROL_FILE), &ref_dat).unwrap();
        let err = CompositeStorage
            .load_array_column_rows_with_row_hint(&ref_dir, "DATA", &[0], None)
            .expect_err("cyclic RefTable must fail");
        assert!(
            err.to_string().contains("cyclic"),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn load_plain_array_column_rejects_huge_nrrow_and_missing_file_before_oom() {
        let dir = tempfile::tempdir().unwrap();
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "DATA",
            PrimitiveType::Float32,
            Some(2),
        )])
        .unwrap();
        let table_dat = TableDatContents::from_snapshot(
            &schema,
            &RecordValue::default(),
            &HashMap::new(),
            usize::MAX as u64,
            "StandardStMan",
            &[],
            true,
        );
        let err = CompositeStorage
            .load_plain_array_column(dir.path(), &table_dat, "DATA", None)
            .expect_err("missing data file must fail before allocation");
        assert!(matches!(err, StorageError::MissingDataFile(_)));

        fs::write(dir.path().join("table.f0"), []).unwrap();
        let err = CompositeStorage
            .load_plain_array_column(dir.path(), &table_dat, "DATA", None)
            .expect_err("huge nrrow must fail fallibly");
        assert!(err.to_string().contains("cannot allocate"));
    }

    #[test]
    fn typed_1d_reads_support_non_f64_incremental_stman_columns() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ism_f32_1d");
        let schema = TableSchema::new(vec![
            ColumnSchema::array_fixed("WEIGHT", PrimitiveType::Float32, vec![2])
                .with_options(ColumnOptions {
                    direct: true,
                    undefined: false,
                })
                .unwrap(),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        for row_idx in 0..3 {
            let arr =
                ArrayD::from_shape_vec(vec![2], vec![row_idx as f32 + 1.0, row_idx as f32 + 10.0])
                    .unwrap();
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "WEIGHT",
                    Value::Array(ArrayValue::Float32(arr)),
                )]))
                .unwrap();
        }
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::IncrementalStMan))
            .unwrap();
        let TableDatResult::Plain(dat) =
            read_table_dat_dispatch(&path.join(TABLE_CONTROL_FILE)).unwrap()
        else {
            panic!("expected plain table");
        };
        let tiled = TiledReadMetadata::open(&path, &dat.column_set.data_managers).unwrap();
        let SelectedArray1DCells::Float32(cells) = CompositeStorage
            .load_array_column_rows_1d_typed_from_plain(&path, &dat, &tiled, "WEIGHT", &[2, 0])
            .expect("ISM Float32 1-D typed load must succeed")
        else {
            panic!("expected Float32 1-D cells");
        };
        assert_eq!(cells.values(), &[3.0, 12.0, 1.0, 10.0]);

        let mut filled = Vec::new();
        let shape = CompositeStorage
            .fill_array_column_rows_1d_typed_from_plain(
                &path,
                &dat,
                &tiled,
                "WEIGHT",
                &[1, 0],
                SelectedArray1DCellsMut::Float32(&mut filled),
            )
            .expect("ISM Float32 1-D typed fill must succeed");
        assert_eq!((shape.row_count, shape.axis0_count), (2, 2));
        assert_eq!(filled, vec![2.0, 11.0, 1.0, 10.0]);
    }

    #[test]
    fn channel_range_overflow_and_misaligned_columns_return_format_mismatch() {
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "DATA",
            PrimitiveType::Float32,
            Some(2),
        )])
        .unwrap();
        let mut dat = TableDatContents::from_snapshot(
            &schema,
            &RecordValue::default(),
            &HashMap::new(),
            1,
            "StandardStMan",
            &[],
            true,
        );
        let tiled = TiledReadMetadata::default();
        let err = CompositeStorage
            .load_array_column_rows_2d_channel_range_typed_from_plain(
                Path::new("/nonexistent"),
                &dat,
                &tiled,
                "DATA",
                &[0],
                usize::MAX,
                1,
            )
            .expect_err("channel_start + channel_count overflow must fail");
        assert!(err.to_string().contains("overflows usize"));

        dat.column_set.columns.push(PlainColumnEntry {
            original_name: "EXTRA".into(),
            dm_seq_nr: 0,
            is_array: true,
        });
        let err = CompositeStorage
            .load_array_column_rows_1d_typed_from_plain(
                Path::new("/nonexistent"),
                &dat,
                &tiled,
                "DATA",
                &[0],
            )
            .expect_err("misaligned binding index must return FormatMismatch");
        assert!(err.to_string().contains("exceeds table descriptor count"));
    }

    #[test]
    fn array_cell_read_buffer_bytes_reads_table_dat_once() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("tiled_buf_once");
        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            "DATA",
            PrimitiveType::Float32,
            vec![2, 4],
        )])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "DATA",
                Value::Array(ArrayValue::Float32(
                    ArrayD::from_shape_vec(vec![2, 4], vec![1.0; 8]).unwrap(),
                )),
            )]))
            .unwrap();
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::TiledShapeStMan))
            .unwrap();

        let before = CONTROL_FILE_READS.with(std::cell::Cell::get);
        let bytes = CompositeStorage
            .array_cell_read_buffer_bytes(&path, "DATA")
            .expect("tiled buffer bytes");
        let reads = CONTROL_FILE_READS.with(std::cell::Cell::get) - before;
        assert!(bytes > 0);
        assert_eq!(reads, 1, "must parse table.dat once");
    }
}
