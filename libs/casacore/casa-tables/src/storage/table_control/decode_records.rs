// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// Read table.dat and dispatch based on the table type marker.
pub(crate) fn read_table_dat_dispatch(path: &Path) -> Result<TableDatResult, StorageError> {
    #[cfg(test)]
    CONTROL_FILE_READS.with(|reads| reads.set(reads.get() + 1));
    let mut io = AipsIo::open(path, AipsOpenOption::Old)?;
    let (table_version, nrrow, big_endian, table_type) = read_table_header(&mut io)?;
    match table_type.as_str() {
        "PlainTable" => {
            let table_desc = read_table_desc(&mut io)?;
            let ncol = table_desc.columns.len();
            let col_is_array: Vec<bool> = table_desc.columns.iter().map(|c| c.is_array).collect();
            let mut column_set = read_column_set(&mut io, table_version, ncol, &col_is_array)?;

            io.getend()?;
            io.close()?;

            // The column set lists its columns in the description's order;
            // a renamed column is listed under the name it had at creation.
            let mut names_on_file = std::collections::HashMap::new();
            for (entry, desc) in column_set.columns.iter_mut().zip(&table_desc.columns) {
                if entry.original_name != desc.col_name {
                    let on_file =
                        std::mem::replace(&mut entry.original_name, desc.col_name.clone());
                    names_on_file.insert(desc.col_name.clone(), on_file);
                }
            }

            let asdm = super::super::asdm_stman::Managers::from_bindings(
                path.parent().unwrap_or_else(|| Path::new(".")),
                &column_set.data_managers,
                nrrow.max(column_set.nrrow),
            );
            Ok(TableDatResult::Plain(TableDatContents {
                nrrow,
                big_endian,
                table_desc,
                column_set,
                names_on_file,
                asdm,
                standard: Default::default(),
                incremental: Default::default(),
            }))
        }
        "RefTable" => {
            let ref_contents = read_ref_table_payload(&mut io, nrrow, big_endian)?;
            io.getend()?;
            io.close()?;
            Ok(TableDatResult::Ref(ref_contents))
        }
        "ConcatTable" => {
            let concat_contents = read_concat_table_payload(&mut io, nrrow, big_endian)?;
            io.getend()?;
            io.close()?;
            Ok(TableDatResult::Concat(concat_contents))
        }
        other => Err(StorageError::FormatMismatch(format!(
            "unsupported table type: {other}"
        ))),
    }
}

/// Read table.dat assuming it contains a PlainTable (backward-compat wrapper).
pub(crate) fn read_table_dat(path: &Path) -> Result<TableDatContents, StorageError> {
    match read_table_dat_dispatch(path)? {
        TableDatResult::Plain(contents) => Ok(contents),
        TableDatResult::Ref(_) => Err(StorageError::FormatMismatch(
            "expected PlainTable but found RefTable".to_string(),
        )),
        TableDatResult::Concat(_) => Err(StorageError::FormatMismatch(
            "expected PlainTable but found ConcatTable".to_string(),
        )),
    }
}

/// Read the AipsIO "RefTable" object payload from inside the "Table" envelope.
pub(crate) fn read_ref_table_file(
    file: std::fs::File,
) -> Result<RefTableDatContents, StorageError> {
    let mut io = AipsIo::new_read_only(file);
    let (_, rows, big_endian, kind) = read_table_header(&mut io)?;
    if kind != "RefTable" {
        return Err(StorageError::FormatMismatch(
            "expected a saved reference table".into(),
        ));
    }
    read_ref_table_payload(&mut io, rows, big_endian)
}

pub(crate) enum TableLink {
    Plain,
    Reference { parent: String, row_count: u64 },
    Concatenation,
}

/// Read the layout and bounded link metadata without opening a row map.
pub(crate) fn read_table_link(path: &Path) -> Result<TableLink, StorageError> {
    let mut io = AipsIo::open(path, AipsOpenOption::Old)?;
    let (_, row_count, _, kind) = read_table_header(&mut io)?;
    match kind.as_str() {
        "PlainTable" => Ok(TableLink::Plain),
        "RefTable" => {
            read_ref_parent(&mut io).map(|(_, parent)| TableLink::Reference { parent, row_count })
        }
        "ConcatTable" => Ok(TableLink::Concatenation),
        other => Err(StorageError::FormatMismatch(format!(
            "unsupported table type: {other}"
        ))),
    }
}

/// Read only the public table keywords of a plain table, stopping before
/// private keywords, column descriptors, and the column set.
pub(crate) fn read_plain_table_keywords(path: &Path) -> Result<Option<RecordValue>, StorageError> {
    let mut io = AipsIo::open(path, AipsOpenOption::Old)?;
    let (_, _, _, kind) = read_table_header(&mut io)?;
    match kind.as_str() {
        "PlainTable" => {
            let _version = io.getstart("TableDesc")?;
            let _name = io.get_string()?;
            let _vers = io.get_string()?;
            let _comment = io.get_string()?;
            let table_keywords = read_table_record(&mut io)?;
            Ok(Some(table_keywords))
        }
        "RefTable" | "ConcatTable" => Ok(None),
        other => Err(StorageError::FormatMismatch(format!(
            "unsupported table type: {other}"
        ))),
    }
}

/// Parse persisted `(nrrow, column_count, data_manager_count)` from already-read
/// `table.dat` bytes without reopening the control file.
pub(crate) fn read_plain_table_shape_from_bytes(
    bytes: &[u8],
) -> Result<(u64, u32, usize), StorageError> {
    let mut io = AipsIo::new_read_only(std::io::Cursor::new(bytes.to_vec()));
    let (table_version, nrrow, _, table_type) = read_table_header(&mut io)?;
    if table_type != "PlainTable" {
        return Err(StorageError::FormatMismatch(format!(
            "expected PlainTable but found {table_type}"
        )));
    }
    let table_desc = read_table_desc(&mut io)?;
    let ncol = table_desc.columns.len();
    let col_is_array: Vec<bool> = table_desc.columns.iter().map(|c| c.is_array).collect();
    let column_set = read_column_set(&mut io, table_version, ncol, &col_is_array)?;
    io.getend()?;
    Ok((nrrow, ncol as u32, column_set.data_managers.len()))
}

pub(crate) enum TableEndianLink {
    Plain { big_endian: bool },
    Reference { parent: String },
    Concatenation,
}

/// Read only the `Table` header endianness flag (and `RefTable` parent path)
/// without parsing the full descriptor or row map.
pub(crate) fn read_table_endian_or_ref(path: &Path) -> Result<TableEndianLink, StorageError> {
    let mut io = AipsIo::open(path, AipsOpenOption::Old)?;
    let (_, _, big_endian, kind) = read_table_header(&mut io)?;
    match kind.as_str() {
        "PlainTable" => Ok(TableEndianLink::Plain { big_endian }),
        "RefTable" => {
            read_ref_parent(&mut io).map(|(_, parent)| TableEndianLink::Reference { parent })
        }
        "ConcatTable" => Ok(TableEndianLink::Concatenation),
        other => Err(StorageError::FormatMismatch(format!(
            "unsupported table type: {other}"
        ))),
    }
}

fn check_remaining_elements(
    io: &AipsIo,
    count: u64,
    min_elem_bytes: u64,
    label: &str,
) -> Result<usize, StorageError> {
    let count_usize = usize::try_from(count).map_err(|_| {
        StorageError::FormatMismatch(format!("{label} count {count} exceeds platform capacity"))
    })?;
    if let Some(remaining) = io.remaining_object_bytes()? {
        let max_items = u64::from(remaining) / min_elem_bytes.max(1);
        if count > max_items {
            return Err(StorageError::FormatMismatch(format!(
                "{label} count {count} exceeds remaining AipsIO object bytes ({remaining})"
            )));
        }
    }
    Ok(count_usize)
}

fn read_ref_parent(io: &mut AipsIo) -> Result<(u32, String), StorageError> {
    let version = io.getstart("RefTable")?;
    if version > 3 {
        return Err(StorageError::FormatMismatch(format!(
            "unsupported RefTable version: {version}"
        )));
    }
    Ok((version, io.get_string()?))
}

pub(super) fn read_ref_table_payload(
    io: &mut AipsIo,
    nrrow: u64,
    big_endian: bool,
) -> Result<RefTableDatContents, StorageError> {
    let (mut contents, ref_nrrow, wide) = read_ref_table_fields(io, nrrow, big_endian)?;
    let elem_width = if wide { 8u64 } else { 4u64 };
    let total = check_remaining_elements(io, ref_nrrow, elem_width, "RefTable row_map")?;
    // Row number vector (chunked at 2^20 per read, no count prefix).
    // Allocate incrementally in chunks so forged lengths still fail at EOF without OOM.
    let max_chunk: usize = 1 << 20;
    let mut row_map = Vec::with_capacity(total.min(max_chunk));
    let mut done: usize = 0;
    while done < total {
        let todo = (total - done).min(max_chunk);
        if wide {
            let mut buf64 = vec![0u64; todo];
            io.get_u64_into(&mut buf64)?;
            row_map.extend_from_slice(&buf64);
        } else {
            let mut buf32 = vec![0u32; todo];
            io.get_u32_into(&mut buf32)?;
            row_map.extend(buf32.into_iter().map(u64::from));
        }
        done += todo;
    }

    io.getend()?;
    contents.row_map = row_map;
    Ok(contents)
}

fn read_ref_table_fields(
    io: &mut AipsIo,
    nrrow: u64,
    big_endian: bool,
) -> Result<(RefTableDatContents, u64, bool), StorageError> {
    let (version, parent_relative_path) = read_ref_parent(io)?;

    // Column name map: C++ serializes std::map<String, String> as a
    // "SimpleOrderedMap" AipsIO object with a default value, count, old incr,
    // then (key, value) pairs.
    let _som_version = io.getstart("SimpleOrderedMap")?;
    let _default_value = io.get_string()?; // old default value (unused)
    let raw_map_count = io.get_u32()?;
    let map_count =
        check_remaining_elements(io, u64::from(raw_map_count), 8, "RefTable column_name_map")?;
    let _old_incr = io.get_u32()?; // old increment (unused)
    let mut column_name_map = Vec::with_capacity(map_count.min(4096));
    for _ in 0..map_count {
        let view_name = io.get_string()?;
        let parent_name = io.get_string()?;
        column_name_map.push((view_name, parent_name));
    }
    io.getend()?;

    // Column names (version > 1 only).
    // C++ writes Vector<String> as an "Array" AipsIO object (version 3):
    //   ndim(u32), shape[ndim](u32...), count(u32), then strings.
    let column_names = if version > 1 {
        let _array_version = io.getstart("Array")?;
        let raw_ndim = io.get_u32()?;
        let ndim = check_remaining_elements(io, u64::from(raw_ndim), 4, "RefTable ndim")?;
        for _ in 0..ndim {
            let _dim = io.get_u32()?;
        }
        let raw_n = io.get_u32()?;
        let n = check_remaining_elements(io, u64::from(raw_n), 4, "RefTable column_names")?;
        let mut names = Vec::with_capacity(n.min(4096));
        for _ in 0..n {
            names.push(io.get_string()?);
        }
        io.getend()?;
        names
    } else {
        // Version 1: derive from map keys.
        column_name_map.iter().map(|(k, _)| k.clone()).collect()
    };

    // Parent row count and row-order flag.
    let (parent_nrrow, row_order, ref_nrrow) = if version > 2 {
        let pnr = io.get_u64()?;
        let ro = io.get_bool()?;
        let rnr = io.get_u64()?;
        (pnr, ro, rnr)
    } else {
        let pnr = io.get_u32()? as u64;
        let ro = io.get_bool()?;
        let rnr = io.get_u32()? as u64;
        (pnr, ro, rnr)
    };

    Ok((
        RefTableDatContents {
            nrrow,
            big_endian,
            parent_relative_path,
            column_name_map,
            column_names,
            parent_nrrow,
            row_order,
            row_map: Vec::new(),
        },
        ref_nrrow,
        version > 2,
    ))
}

pub(crate) struct SelectedRefRows {
    pub(crate) parent_relative_path: String,
    pub(crate) parent_column: String,
    pub(crate) rows: Vec<Option<usize>>,
}

/// Read a saved reference's selected row numbers without loading the whole
/// row map. An out-of-range row has no parent, as with an indexed forward.
pub(crate) fn read_selected_ref_rows(
    path: &Path,
    column: &str,
    rows: &[usize],
) -> Result<Option<SelectedRefRows>, StorageError> {
    let file = std::fs::File::open(path)?;
    let file_bytes = file.metadata()?.len();
    let mut io = AipsIo::new_read_only(file);
    let (_, nrrow, big_endian, kind) = read_table_header(&mut io)?;
    if kind != "RefTable" {
        return Err(StorageError::FormatMismatch(
            "expected a saved reference table".into(),
        ));
    }
    let (reference, count, wide) = read_ref_table_fields(&mut io, nrrow, big_endian)?;
    if !reference.column_names.iter().any(|name| name == column) {
        return Ok(None);
    }
    let width = if wide { 8 } else { 4 };
    let row_map_end = io.getpos()?.saturating_add(count.saturating_mul(width));
    if row_map_end > file_bytes {
        return Err(StorageError::FormatMismatch(
            "truncated reference row map".into(),
        ));
    }

    let mut order: Vec<_> = rows
        .iter()
        .enumerate()
        .filter_map(|(slot, &row)| ((row as u64) < count).then_some((row as u64, slot)))
        .collect();
    order.sort_unstable();
    let mut selected = vec![None; rows.len()];
    let mut next_row = 0;
    let mut parent = None;
    for (row, slot) in order {
        if row >= next_row {
            io.skip_bytes(ref_row_bytes(row - next_row, width)?)?;
            let mapped = if wide {
                io.get_u64()?
            } else {
                u64::from(io.get_u32()?)
            };
            parent = Some(usize::try_from(mapped).map_err(|_| {
                StorageError::FormatMismatch("reference parent row does not fit usize".into())
            })?);
            next_row = row + 1;
        }
        selected[slot] = parent;
    }
    io.skip_bytes(ref_row_bytes(count - next_row, width)?)?;
    io.getend()?;
    io.getend()?;
    let parent_column = reference.parent_column(column).to_owned();
    Ok(Some(SelectedRefRows {
        parent_relative_path: reference.parent_relative_path,
        parent_column,
        rows: selected,
    }))
}

fn ref_row_bytes(count: u64, width: u64) -> Result<u32, StorageError> {
    u32::try_from(count.saturating_mul(width)).map_err(|_| {
        StorageError::FormatMismatch("reference row map exceeds its AipsIO object".into())
    })
}

/// Read the AipsIO "ConcatTable" object payload from inside the "Table" envelope.
pub(super) fn read_concat_table_payload(
    io: &mut AipsIo,
    nrrow: u64,
    big_endian: bool,
) -> Result<ConcatTableDatContents, StorageError> {
    let version = io.getstart("ConcatTable")?;
    if version > 0 {
        return Err(StorageError::FormatMismatch(format!(
            "unsupported ConcatTable version: {version}"
        )));
    }

    // Number of constituent tables.
    let raw_ntable = io.get_u32()?;
    let ntable = check_remaining_elements(io, u64::from(raw_ntable), 4, "ConcatTable table_paths")?;
    let mut table_paths = Vec::with_capacity(ntable.min(4096));
    for _ in 0..ntable {
        table_paths.push(io.get_string()?);
    }

    // Block<String> subtable names: C++ serializes via operator<<(AipsIO, Block<String>)
    // which wraps in an AipsIO "Block" object envelope (version 1).
    let _block_version = io.getstart("Block")?;
    let raw_nsub = io.get_u32()?;
    let nsub = check_remaining_elements(io, u64::from(raw_nsub), 4, "ConcatTable sub_table_names")?;
    let mut sub_table_names = Vec::with_capacity(nsub.min(4096));
    for _ in 0..nsub {
        sub_table_names.push(io.get_string()?);
    }
    io.getend()?; // Block

    io.getend()?; // ConcatTable

    Ok(ConcatTableDatContents {
        nrrow,
        big_endian,
        table_paths,
        sub_table_names,
    })
}

pub(super) fn read_table_desc(io: &mut AipsIo) -> Result<TableDescContents, StorageError> {
    let version = io.getstart("TableDesc")?;

    let name = io.get_string()?;
    let vers = io.get_string()?;
    let comment = io.get_string()?;

    let table_keywords = read_table_record(io)?;

    let private_keywords = if version >= 2 {
        read_table_record(io)?
    } else {
        RecordValue::default()
    };

    // ColumnDescSet: read ncol then each column
    let ncol = io.get_u32()?;
    let mut columns = Vec::with_capacity(ncol as usize);
    for _ in 0..ncol {
        columns.push(read_column_desc(io)?);
    }

    io.getend()?;

    Ok(TableDescContents {
        name,
        version: vers,
        comment,
        table_keywords,
        private_keywords,
        columns,
    })
}

pub(super) fn read_column_desc(io: &mut AipsIo) -> Result<ColumnDescContents, StorageError> {
    // ColumnDesc wrapper
    let _col_desc_version = io.get_u32()?; // version=1
    let class_name = io.get_string()?;

    let class_info = parse_column_class_name(&class_name).ok_or_else(|| {
        StorageError::FormatMismatch(format!("unknown column class name: {class_name}"))
    })?;

    let (primitive_type, is_array) = match class_info {
        ColumnClassInfo::Typed {
            primitive_type,
            is_array,
        } => (Some(primitive_type), is_array),
        ColumnClassInfo::Record => (None, false),
    };

    // BaseColumnDesc
    let _base_version = io.get_u32()?; // version=1
    let col_name = io.get_string()?;
    let comment = io.get_string()?;
    let data_manager_type = io.get_string()?;
    let data_manager_group = io.get_string()?;
    let data_type_i32 = io.get_i32()?;
    let data_type = CasacoreDataType::from_i32(data_type_i32).ok_or_else(|| {
        StorageError::FormatMismatch(format!("unknown data type: {data_type_i32}"))
    })?;
    let option = io.get_i32()?;
    let nrdim = io.get_i32()?;

    // C++ writes shape for ALL non-scalar columns (if !isScalar_p),
    // regardless of nrdim. This includes array columns with nrdim=0.
    let shape = if is_array {
        read_iposition(io)?
    } else {
        vec![]
    };

    let max_length = io.get_u32()?;

    let keywords = read_table_record(io)?;

    // Type-specific descriptor (ScalarColumnDesc or ArrayColumnDesc)
    let _type_version = io.get_u32()?; // version=1
    let scalar_default = if is_array {
        let _has_default = io.get_bool()?;
        Default::default()
    } else if let Some(ty) = primitive_type {
        if data_type != CasacoreDataType::from_primitive_type(ty, false) {
            return Err(StorageError::FormatMismatch(format!(
                "scalar column {col_name} has incompatible type {data_type:?} for {class_name}"
            )));
        }
        let Value::Scalar(value) = read_record_field_value(io, data_type)? else {
            return Err(StorageError::FormatMismatch(format!(
                "invalid scalar default for {col_name}"
            )));
        };
        crate::schema::ScalarDefault::new(value)
    } else {
        // ScalarRecordColumnDesc has no default value.
        Default::default()
    };

    Ok(ColumnDescContents {
        class_name,
        col_name,
        comment,
        data_manager_type,
        data_manager_group,
        data_type,
        option,
        nrdim,
        shape,
        max_length,
        scalar_default,
        keywords,
        is_array,
        primitive_type,
    })
}

pub(super) fn read_column_set(
    io: &mut AipsIo,
    _table_version: u32,
    ncol: usize,
    col_is_array: &[bool],
) -> Result<ColumnSetContents, StorageError> {
    let version = io.get_i32()?; // negative: -2 or -3

    let (nrrow, storage) = if version == -3 {
        let nr = io.get_u64()?;
        let kind = io.get_i32()?;
        let block_size = io.get_i32()?;
        (nr, Some(ColumnSetStorage { kind, block_size }))
    } else {
        (u64::from(io.get_u32()?), None)
    };

    let seq_count = io.get_u32()?;

    let num_dm = io.get_u32()?;
    let mut data_managers = Vec::with_capacity(num_dm as usize);
    for _ in 0..num_dm {
        let type_name = io.get_string()?;
        let seq_nr = io.get_u32()?;
        data_managers.push(DataManagerEntry {
            type_name,
            seq_nr,
            data: Vec::new(),
        });
    }

    // Read PlainColumn entries (one per column in the table)
    let mut columns = Vec::with_capacity(ncol);
    for &is_array in &col_is_array[..ncol] {
        columns.push(read_plain_column(io, is_array)?);
    }

    // Read DM data blobs (one per data manager) — preserve for StandardStMan
    for dm in &mut data_managers {
        let len = io.get_u32()?;
        if len > 0 {
            let mut buf = vec![0u8; len as usize];
            io.get_u8_into(&mut buf)?;
            dm.data = buf;
        }
    }

    Ok(ColumnSetContents {
        nrrow,
        storage,
        seq_count,
        data_managers,
        columns,
    })
}

pub(super) fn read_plain_column(
    io: &mut AipsIo,
    is_array: bool,
) -> Result<PlainColumnEntry, StorageError> {
    let _version = io.get_u32()?; // version=2
    let original_name = io.get_string()?;

    // Type-specific derived data (ScaColData or ArrColData)
    let _derived_version = io.get_u32()?; // version=1
    let dm_seq_nr = io.get_u32()?;

    if is_array {
        // ArrColData: shapeColDef (bool) + optional shapeCol (IPosition)
        let shape_col_def = io.get_bool()?;
        if shape_col_def {
            // C++ writes IPosition via ios << shapeCol_p (AipsIO object, not string)
            let _shape_col = read_iposition(io)?;
        }
    }

    Ok(PlainColumnEntry {
        original_name,
        dm_seq_nr,
        is_array,
    })
}

// ---------------------------------------------------------------------------
// IPosition helpers
// ---------------------------------------------------------------------------

pub(crate) fn read_iposition(io: &mut AipsIo) -> Result<Vec<i32>, StorageError> {
    let _version = io.getstart("IPosition")?;
    let n = io.get_u32()?;
    let mut values = vec![0i32; n as usize];
    io.get_i32_into(&mut values)?;
    io.getend()?;
    Ok(values)
}

// ---------------------------------------------------------------------------
// TableRecord / RecordDesc helpers
// ---------------------------------------------------------------------------

struct ParsedRecordField {
    name: String,
    data_type: CasacoreDataType,
    sub_desc: Vec<ParsedRecordField>,
    fixed_array_shape: Option<Vec<i32>>,
    comment: String,
}

/// Read a C++ `Record` (serialized as `"RecordRep"`) from AipsIO.
///
/// This is the format used by `TSMCube::values_p` in tiled storage managers.
/// Structurally identical to `TableRecord` but uses a different AipsIO type name.
pub(crate) fn read_record_rep(io: &mut AipsIo) -> Result<RecordValue, StorageError> {
    read_record_object(io, RecordEnvelope::RecordRep, 0)
}

/// Read a C++ `Record` object.
///
/// C++ `RecordRep::putRecord` writes a single `"Record"` v1 envelope containing
/// `RecordDesc`, `recordType` (Int), then the raw field data. There is no nested
/// `"RecordRep"` envelope — that name is only used in `TableRecord` context.
///
/// The TSMCube `values` field uses this format (`ios << values_p` in TSMCube.cc).
pub(crate) fn read_record(io: &mut AipsIo) -> Result<RecordValue, StorageError> {
    read_record_object(io, RecordEnvelope::Record, 0)
}

/// Read a standalone casacore `TableRecord`, such as a saved image region.
///
/// Returns an error if the file cannot be opened or decoded as a `TableRecord`.
pub fn read_table_record_file(path: &Path) -> Result<RecordValue, StorageError> {
    let mut io = AipsIo::open(path, AipsOpenOption::Old)?;
    read_table_record(&mut io)
}

pub(super) fn read_table_record(io: &mut AipsIo) -> Result<RecordValue, StorageError> {
    read_record_object(io, RecordEnvelope::TableRecord, 0)
}

fn read_record_object(
    io: &mut AipsIo,
    envelope: RecordEnvelope,
    depth: usize,
) -> Result<RecordValue, StorageError> {
    check_record_depth(depth)?;
    let _version = io.getstart(envelope.name())?;
    let desc = read_record_desc_depth(io, depth)?;
    let is_fixed = match io.get_i32()? {
        0 => true,
        1 => false,
        other => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported recordType {other} (expected 0=Fixed or 1=Variable)"
            )));
        }
    };
    let record = read_record_data(io, envelope, desc, is_fixed, depth)?;
    io.getend()?;
    Ok(record)
}

fn read_record_data(
    io: &mut AipsIo,
    envelope: RecordEnvelope,
    desc: Vec<ParsedRecordField>,
    is_fixed: bool,
    depth: usize,
) -> Result<RecordValue, StorageError> {
    let mut fields = Vec::with_capacity(desc.len());
    let mut pending_meta: Vec<(usize, String, Option<Vec<i32>>)> = Vec::new();
    for (idx, field) in desc.into_iter().enumerate() {
        let value = match field.data_type {
            CasacoreDataType::TpRecord => {
                // Match TableRecordRep::getData / RecordRep::getData:
                // nonempty sub-RecordDesc means inline payload with Fixed layout;
                // empty sub-RecordDesc means a full child object envelope.
                let sub = if field.sub_desc.is_empty() {
                    read_record_object(io, envelope.child(), depth + 1)?
                } else {
                    read_record_data(io, envelope, field.sub_desc, true, depth + 1)?
                };
                Value::Record(sub)
            }
            CasacoreDataType::TpTable if !envelope.allows_tables() => {
                return Err(StorageError::FormatMismatch(format!(
                    "TpTable field '{}' is invalid inside {}",
                    field.name,
                    envelope.name()
                )));
            }
            dt => read_record_field_value(io, dt)?,
        };
        if !field.comment.is_empty() || field.fixed_array_shape.is_some() {
            pending_meta.push((idx, field.comment, field.fixed_array_shape));
        }
        fields.push(RecordField::new(field.name, value));
    }
    let mut record = RecordValue::new(fields);
    if is_fixed {
        record.set_fixed(true);
    }
    for (idx, comment, fixed_shape) in pending_meta {
        let name = record.fields()[idx].name.clone();
        if !comment.is_empty() {
            record.set_field_comment(&name, comment);
        }
        if let Some(shape) = fixed_shape {
            record.set_fixed_array_shape(&name, Some(shape));
        }
    }
    Ok(record)
}

fn read_record_desc_depth(
    io: &mut AipsIo,
    depth: usize,
) -> Result<Vec<ParsedRecordField>, StorageError> {
    check_record_depth(depth)?;
    let version = io.getstart("RecordDesc")?;
    if !matches!(version, 1 | 2) {
        return Err(StorageError::FormatMismatch(format!(
            "unsupported RecordDesc version: {version}"
        )));
    }
    let nfields = io.get_i32()?;
    if nfields < 0 {
        return Err(StorageError::FormatMismatch(format!(
            "negative RecordDesc field count: {nfields}"
        )));
    }
    let mut desc: Vec<ParsedRecordField> = Vec::new();
    let mut seen = std::collections::HashSet::new();

    for _ in 0..nfields {
        let name = io.get_string()?;
        let duplicate = if nfields <= 16 {
            desc.iter().any(|field| field.name == name)
        } else {
            !seen.insert(name.clone())
        };
        if duplicate {
            return Err(StorageError::FormatMismatch(format!(
                "duplicate RecordDesc field name: '{name}'"
            )));
        }
        let type_i32 = io.get_i32()?;
        let data_type = CasacoreDataType::from_i32(type_i32).ok_or_else(|| {
            StorageError::FormatMismatch(format!("unknown RecordDesc field type: {type_i32}"))
        })?;

        let mut sub_desc = Vec::new();
        let mut fixed_array_shape = None;
        if data_type == CasacoreDataType::TpRecord {
            sub_desc = read_record_desc_depth(io, depth + 1)?;
        } else if is_array_data_type(data_type) {
            let shape = read_iposition(io)?;
            if shape.iter().any(|&dim| dim < -1) {
                return Err(StorageError::FormatMismatch(format!(
                    "invalid negative RecordDesc array extent in field '{name}': {shape:?}"
                )));
            }
            if shape.as_slice() != [-1] {
                fixed_array_shape = Some(shape);
            }
        } else if data_type == CasacoreDataType::TpTable {
            let _table_desc_name = io.get_string()?;
        }

        let comment = if version > 1 {
            io.get_string()?
        } else {
            String::new()
        };
        desc.push(ParsedRecordField {
            name,
            data_type,
            sub_desc,
            fixed_array_shape,
            comment,
        });
    }

    io.getend()?;
    Ok(desc)
}

pub(super) fn read_record_field_value(
    io: &mut AipsIo,
    dt: CasacoreDataType,
) -> Result<Value, StorageError> {
    match dt {
        CasacoreDataType::TpBool => Ok(Value::Scalar(ScalarValue::Bool(io.get_bool()?))),
        CasacoreDataType::TpUChar => Ok(Value::Scalar(ScalarValue::UInt8(io.get_u8()?))),
        CasacoreDataType::TpShort => Ok(Value::Scalar(ScalarValue::Int16(io.get_i16()?))),
        CasacoreDataType::TpUShort => Ok(Value::Scalar(ScalarValue::UInt16(io.get_u16()?))),
        CasacoreDataType::TpInt => Ok(Value::Scalar(ScalarValue::Int32(io.get_i32()?))),
        CasacoreDataType::TpUInt => Ok(Value::Scalar(ScalarValue::UInt32(io.get_u32()?))),
        CasacoreDataType::TpFloat => Ok(Value::Scalar(ScalarValue::Float32(io.get_f32()?))),
        CasacoreDataType::TpDouble => Ok(Value::Scalar(ScalarValue::Float64(io.get_f64()?))),
        CasacoreDataType::TpComplex => {
            Ok(Value::Scalar(ScalarValue::Complex32(io.get_complex32()?)))
        }
        CasacoreDataType::TpDComplex => {
            Ok(Value::Scalar(ScalarValue::Complex64(io.get_complex64()?)))
        }
        CasacoreDataType::TpString => Ok(Value::Scalar(ScalarValue::String(io.get_string()?))),
        CasacoreDataType::TpInt64 => Ok(Value::Scalar(ScalarValue::Int64(io.get_i64()?))),
        CasacoreDataType::TpRecord => {
            let record = read_table_record(io)?;
            Ok(Value::Record(record))
        }
        // Table reference keyword — stores a subtable path as a string.
        // C++ casacore writes these via `TableKeywordSet::toRecord()` and
        // the `TableAttr` class. We represent them as plain string values
        // so the keyword name→path mapping is preserved.
        CasacoreDataType::TpTable => Ok(Value::TableRef(io.get_string()?)),
        // Array types — used in hypercolumn definitions and cube metadata.
        CasacoreDataType::TpArrayBool
        | CasacoreDataType::TpArrayUChar
        | CasacoreDataType::TpArrayShort
        | CasacoreDataType::TpArrayUShort
        | CasacoreDataType::TpArrayInt
        | CasacoreDataType::TpArrayUInt
        | CasacoreDataType::TpArrayFloat
        | CasacoreDataType::TpArrayDouble
        | CasacoreDataType::TpArrayComplex
        | CasacoreDataType::TpArrayDComplex
        | CasacoreDataType::TpArrayString
        | CasacoreDataType::TpArrayInt64 => read_array_record_field(io, dt),
        _ => Err(StorageError::FormatMismatch(format!(
            "unsupported record field type: {dt:?}"
        ))),
    }
}

/// Read an array-typed record field from AipsIO.
///
/// C++ RecordRep uses type-specific names: `"Array<String>"`, `"Array<float>"`, etc.
/// The reader peeks the actual type name and uses it for `getstart`.
pub(super) fn read_array_record_field(
    io: &mut AipsIo,
    dt: CasacoreDataType,
) -> Result<Value, StorageError> {
    // C++ writes different type names depending on the element type.
    // Peek the actual type name and use it for getstart.
    let type_name = io.get_next_type()?;
    let version = io.getstart(&type_name)?;
    let ndim = io.get_u32()? as usize;

    // Older versions (< 3) include an origin before the shape.
    if version < 3 {
        for _ in 0..ndim {
            let _origin = io.get_i32()?;
        }
    }

    // Shape: ndim × u32 (NOT an IPosition AipsIO object).
    let mut shape = Vec::with_capacity(ndim.max(1));
    let mut elements = 1_usize;
    for _ in 0..ndim {
        let extent = io.get_u32()? as usize;
        elements = elements
            .checked_mul(extent)
            .ok_or(casa_aipsio::AipsIoObjectError::LengthOverflow)?;
        shape.push(extent);
    }
    let count = if ndim == 0 {
        // Older casa-rs omitted the count and value for this exact v3 frame.
        // The declared frame boundary leaves the next record field intact.
        let legacy_name = version == 3
            && dt
                .to_primitive_type()
                .is_some_and(|primitive| type_name == record_array_object_name(primitive));
        let count = match io.remaining_object_bytes()? {
            Some(0) if legacy_name => 0,
            Some(0..4) => return Err(casa_aipsio::AipsIoObjectError::ReadBeyondEndOfObject.into()),
            _ => io.get_u32()?,
        };
        if count != 0 {
            return Err(StorageError::FormatMismatch(format!(
                "rank-zero record array has element count {count}, expected 0"
            )));
        }
        // casacore's empty IPosition has zero elements. A rank-zero
        // ndarray holds one element, so represent the empty shape as [0].
        shape.push(0);
        0
    } else {
        // ArrayIO.tcc requires equality even when the extra flags would
        // fit in the padding of the last packed byte.
        let count = io.get_u32()? as usize;
        if count != elements {
            return Err(StorageError::FormatMismatch(format!(
                "record array of shape {shape:?} has element count {count}, expected {elements}"
            )));
        }
        count
    };

    let av = match dt {
        CasacoreDataType::TpArrayBool => {
            let mut vals = vec![false; count];
            // casacore's TypeIO stores Booleans bit-packed, eight to a byte.
            io.get_bool_into(&mut vals)?;
            ArrayValue::Bool(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayUChar => {
            let mut vals = vec![0u8; count];
            for v in vals.iter_mut() {
                *v = io.get_u8()?;
            }
            ArrayValue::UInt8(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayShort => {
            let mut vals = vec![0i16; count];
            for v in vals.iter_mut() {
                *v = io.get_i16()?;
            }
            ArrayValue::Int16(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayUShort => {
            let mut vals = vec![0u16; count];
            for v in vals.iter_mut() {
                *v = io.get_u16()?;
            }
            ArrayValue::UInt16(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayInt => {
            let mut vals = vec![0i32; count];
            for v in vals.iter_mut() {
                *v = io.get_i32()?;
            }
            ArrayValue::Int32(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayUInt => {
            let mut vals = vec![0u32; count];
            for v in vals.iter_mut() {
                *v = io.get_u32()?;
            }
            ArrayValue::UInt32(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayFloat => {
            let mut vals = vec![0f32; count];
            for v in vals.iter_mut() {
                *v = io.get_f32()?;
            }
            ArrayValue::Float32(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayDouble => {
            let mut vals = vec![0f64; count];
            for v in vals.iter_mut() {
                *v = io.get_f64()?;
            }
            ArrayValue::Float64(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayComplex => {
            let mut vals = vec![Complex32::new(0.0, 0.0); count];
            for v in vals.iter_mut() {
                *v = io.get_complex32()?;
            }
            ArrayValue::Complex32(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayDComplex => {
            let mut vals = vec![Complex64::new(0.0, 0.0); count];
            for v in vals.iter_mut() {
                *v = io.get_complex64()?;
            }
            ArrayValue::Complex64(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayString => {
            let mut vals = Vec::with_capacity(count);
            for _ in 0..count {
                vals.push(io.get_string()?);
            }
            ArrayValue::String(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        CasacoreDataType::TpArrayInt64 => {
            let mut vals = vec![0i64; count];
            for v in vals.iter_mut() {
                *v = io.get_i64()?;
            }
            ArrayValue::Int64(
                ArrayD::from_shape_vec(IxDyn(&shape).f(), vals)
                    .map_err(|e| StorageError::FormatMismatch(format!("array shape: {e}")))?,
            )
        }
        _ => {
            return Err(StorageError::FormatMismatch(format!(
                "unsupported array record field type: {dt:?}"
            )));
        }
    };

    io.getend()?;
    Ok(Value::Array(av))
}
