// SPDX-License-Identifier: LGPL-3.0-or-later
//! Which of a tiled manager's bound columns its tiles hold, and in which
//! order.
//!
//! A hypercolumn has data, coordinate and id columns, and all of them are
//! bound to its tiled manager. Only the data columns are stored in the
//! tiles; each hypercube keeps its id values and coordinate vectors in its
//! values record. The data columns are those the hypercolumn definition in
//! the table description lists, in its order; without a definition, every
//! bound column is a data column, in binding (table description) order.
//!
//! casacore lays a tile out over the data columns by descending tile pixel
//! size, with Bool (bit-packed) last. Its sort is not stable, whatever
//! `TiledStMan::setup` says: `GenSortIndirect` sorts ascending, breaking
//! ties by position, and then reverses the whole result for a descending
//! sort. Columns of equal pixel size therefore come out in descending
//! position in the data column list.
//!
//! casa-rs reads and writes every tiled manager's tiles this way (#730,
//! #755). Earlier casa-rs wrote a hypercolumn of several array columns in
//! binding order. Wherever that is not casacore's order, whether the
//! columns' pixel sizes differ or are equal (their ties reversed), this
//! reader takes one column's cells for another's, and casacore never could
//! read the table. Such a table must be converted from values decoded in
//! binding order, by the earlier casa-rs: opened and saved with this one, it
//! keeps the exchanged cells (#764 review). A hypercolumn of one column, as
//! the MeasurementSet writers lay out every column, is unaffected. casacore
//! allows id columns only in a `TiledDataStMan`; all tiled managers may
//! have coordinate columns, which casa-rs validates and reads from each
//! hypercube's values record.
//!
//! # C++ reference
//!
//! `TiledStMan::setup` (the data columns and the sort),
//! `GenSortIndirect::insSort` and `isAscending` (the tie order),
//! `TiledStMan::getLengthOffset` (the layout), `TSMDataColumn::TSMDataColumn`
//! (the pixel sizes), `TableDesc::hypercolumnDesc` (the definition, private
//! keyword `Hypercolumn_<name>`) and `ColumnSet::getFile` (binding order).

use std::borrow::Cow;
use std::cmp::Reverse;

use casa_core::{ArrayValue, RecordValue, Value};

use super::super::StorageError;
use super::super::data_type::CasacoreDataType;
use super::super::hypercolumn::HYPERCOLUMN_PREFIX;
use super::super::table_control::{ColumnDescContents, PlainColumnEntry, TableDescContents};
use super::{TiledStManHeader, TiledVariant, checked_tile_layout, tile_element_size};

/// Role of a bound column in a tiled storage manager.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum TiledColumnRole {
    /// Stored in the tile buckets at this tile column index.
    Data(usize),
    /// Stored as a 1-D coordinate array in each hypercube's values record along `axis`.
    Coord { axis: usize },
    /// Stored as a per-hypercube scalar identifier in each hypercube's values record.
    Id,
}

/// The tile columns and hypercube-record columns of one tiled manager.
pub(super) struct TileColumns<'h> {
    /// The manager's header with `col_data_types` holding only the tile
    /// columns, in tile order. Tile layout functions take this header. It
    /// is borrowed when the tile order is the binding order.
    pub(super) header: Cow<'h, TiledStManHeader>,
    /// For each bound column, in binding order, its role in the manager.
    pub(super) roles: Vec<TiledColumnRole>,
}

impl TileColumns<'_> {
    /// Returns the tile column index for `bound_index` if it is a data column.
    pub(super) fn tile_index(&self, bound_index: usize) -> Option<usize> {
        match self.roles.get(bound_index) {
            Some(&TiledColumnRole::Data(tile)) => Some(tile),
            _ => None,
        }
    }
}

/// One past the last of `rows`, saturating at `usize::MAX`, the rows a read or
/// patch of them reaches; none for no rows.
pub(super) fn rows_reached(rows: &[usize]) -> usize {
    rows.iter().max().map_or(0, |&row| row.saturating_add(1))
}

struct HypercolumnDef {
    data: Vec<String>,
    coord: Vec<String>,
    id: Vec<String>,
}

/// Classify and order a tiled manager's bound columns into its tile data
/// columns (in casacore tile order) and its hypercube-record `Coord` / `Id`
/// columns.
///
/// For a `TiledDataStMan` only: a row maps to the last hypercube axis, so a
/// data column must have exactly one axis fewer than the hypercube.
/// casacore spreads rows over every axis after a data column's cell axes
/// (`TiledDataStMan::getHypercube`), so a hypercolumn with more than one of
/// them is refused, not misread; so are scalar data columns, whose rows
/// casa-rs does not read. These refusals come before any read or write.
///
/// An owned `header` is reordered in place; a borrowed one is cloned only
/// when the tile order is not the binding order.
///
/// `rows_read` is one past the last row the caller reads or patches
/// ([`rows_reached`]; a whole-table load reaches every row).
pub(super) fn tile_columns<'h>(
    variant: &TiledVariant,
    mut header: Cow<'h, TiledStManHeader>,
    bound: &[&ColumnDescContents],
    table_desc: &TableDescContents,
    rows_read: usize,
) -> Result<TileColumns<'h>, StorageError> {
    let is_data_stman = matches!(variant, TiledVariant::Data { .. });
    // Earlier casa-rs wrote a manager with no rows as a header listing no
    // column types and no hypercube (#755). That form holds no rows, so one
    // claiming rows, or read at any row, is refused; otherwise the header
    // takes the bound columns' types, so a read indexes them as any other
    // (#764 review).
    if !is_data_stman
        && header.col_data_types.is_empty()
        && header.cubes.is_empty()
        && !bound.is_empty()
    {
        if header.nrrow != 0 || rows_read != 0 {
            return Err(StorageError::FormatMismatch(format!(
                "tiled manager {} lists no column types but holds {} rows and is read to row {}",
                header.seq_nr, header.nrrow, rows_read
            )));
        }
        header.to_mut().col_data_types = bound.iter().map(|desc| desc.data_type).collect();
        return Ok(TileColumns {
            header,
            roles: (0..bound.len()).map(TiledColumnRole::Data).collect(),
        });
    }
    if bound.len() != header.col_data_types.len() {
        return Err(StorageError::FormatMismatch(format!(
            "tiled manager {} binds {} columns but its header lists {}",
            header.seq_nr,
            bound.len(),
            header.col_data_types.len()
        )));
    }
    let names: Vec<&str> = bound.iter().map(|desc| desc.col_name.as_str()).collect();
    let definition =
        hypercolumn_definition(&header.hypercolumn_name, &table_desc.private_keywords)?;
    let (order, roles) = match definition {
        Some(def) => classify_defined_columns(variant, &header, bound, &names, &def)?,
        None => classify_undefined_columns(is_data_stman, &header, bound)?,
    };

    if !order.iter().copied().eq(0..bound.len()) {
        let tile_types = order
            .iter()
            .map(|&column| header.col_data_types[column])
            .collect();
        header.to_mut().col_data_types = tile_types;
    }
    Ok(TileColumns { header, roles })
}

fn classify_undefined_columns(
    is_data_stman: bool,
    header: &TiledStManHeader,
    bound: &[&ColumnDescContents],
) -> Result<(Vec<usize>, Vec<TiledColumnRole>), StorageError> {
    let order = sort_tile_order((0..bound.len()).collect(), &header.col_data_types);
    if is_data_stman {
        for &column in &order {
            check_data_column_axes(header, bound[column])?;
        }
    }
    let mut roles = vec![TiledColumnRole::Id; bound.len()];
    for (tile, &column) in order.iter().enumerate() {
        roles[column] = TiledColumnRole::Data(tile);
    }
    Ok((order, roles))
}

fn classify_defined_columns(
    variant: &TiledVariant,
    header: &TiledStManHeader,
    bound: &[&ColumnDescContents],
    names: &[&str],
    def: &HypercolumnDef,
) -> Result<(Vec<usize>, Vec<TiledColumnRole>), StorageError> {
    let is_data_stman = matches!(variant, TiledVariant::Data { .. });
    if !def.id.is_empty() && !is_data_stman {
        return Err(StorageError::FormatMismatch(format!(
            "hypercolumn {} defines id columns under {}; only TiledDataStMan supports id columns",
            header.hypercolumn_name,
            variant.manager_name()
        )));
    }

    let mut roles: Vec<Option<TiledColumnRole>> = vec![None; bound.len()];
    let mut raw_data_order = Vec::with_capacity(def.data.len());
    for name in &def.data {
        let pos = names
            .iter()
            .position(|bound| bound == name)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "hypercolumn {} data column '{name}' is not bound to its tiled manager",
                    header.hypercolumn_name
                ))
            })?;
        if raw_data_order.contains(&pos) {
            return Err(StorageError::FormatMismatch(format!(
                "hypercolumn {} lists data column '{name}' more than once",
                header.hypercolumn_name
            )));
        }
        raw_data_order.push(pos);
    }

    let order = sort_tile_order(raw_data_order, &header.col_data_types);
    if is_data_stman {
        for &column in &order {
            check_data_column_axes(header, bound[column])?;
        }
    }
    for (tile, &column) in order.iter().enumerate() {
        roles[column] = Some(TiledColumnRole::Data(tile));
    }

    for name in &def.id {
        let pos = names
            .iter()
            .position(|bound| bound == name)
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "hypercolumn {} id column '{name}' is not bound to its tiled manager",
                    header.hypercolumn_name
                ))
            })?;
        if roles[pos].is_some() {
            return Err(StorageError::FormatMismatch(format!(
                "hypercolumn {} assigns multiple roles to column '{name}'",
                header.hypercolumn_name
            )));
        }
        roles[pos] = Some(TiledColumnRole::Id);
    }

    assign_coord_roles(variant, header, bound, names, &def.coord, &mut roles)?;

    let resolved = roles
        .into_iter()
        .enumerate()
        .map(|(col_idx, role)| {
            role.ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "bound column '{}' is not listed in hypercolumn {} definition",
                    bound[col_idx].col_name, header.hypercolumn_name
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok((order, resolved))
}

fn assign_coord_roles(
    variant: &TiledVariant,
    header: &TiledStManHeader,
    bound: &[&ColumnDescContents],
    names: &[&str],
    coords: &[String],
    roles: &mut [Option<TiledColumnRole>],
) -> Result<(), StorageError> {
    let nrdim = header.nrdim as usize;
    let is_cell = matches!(variant, TiledVariant::Cell { .. });
    let cell_ndim = if is_cell {
        nrdim
    } else {
        nrdim.saturating_sub(1)
    };
    for (axis, name) in coords.iter().enumerate() {
        if name.is_empty() {
            continue;
        }
        let Some(col_idx) = names.iter().position(|bound_name| *bound_name == name) else {
            continue;
        };
        if roles[col_idx].is_some() {
            return Err(StorageError::FormatMismatch(format!(
                "hypercolumn {} assigns multiple roles to column '{name}'",
                header.hypercolumn_name
            )));
        }
        if axis >= nrdim {
            return Err(StorageError::FormatMismatch(format!(
                "hypercolumn {} coordinate column '{name}' axis {axis} exceeds nrdim {nrdim}",
                header.hypercolumn_name
            )));
        }
        let col_desc = bound[col_idx];
        if col_desc.is_record() {
            return Err(StorageError::FormatMismatch(format!(
                "hypercolumn {} coordinate column '{name}' cannot be a record column",
                header.hypercolumn_name
            )));
        }
        if axis < cell_ndim {
            if !col_desc.is_array || (col_desc.nrdim != 1 && col_desc.nrdim >= 0) {
                return Err(StorageError::FormatMismatch(format!(
                    "hypercolumn {} vector coordinate column '{name}' on axis {axis} must be a 1-D array column",
                    header.hypercolumn_name
                )));
            }
        } else if axis == cell_ndim && !is_cell && nrdim > 0 {
            if col_desc.is_array {
                return Err(StorageError::FormatMismatch(format!(
                    "hypercolumn {} scalar coordinate column '{name}' on row axis {axis} cannot be an array column",
                    header.hypercolumn_name
                )));
            }
        } else {
            return Err(StorageError::FormatMismatch(format!(
                "hypercolumn {} coordinate column '{name}' has invalid axis {axis} for {}",
                header.hypercolumn_name,
                variant.manager_name()
            )));
        }
        roles[col_idx] = Some(TiledColumnRole::Coord { axis });
    }
    Ok(())
}

/// Refuse a `TiledDataStMan` data column whose rows are not one hypercube
/// axis each: a scalar column, one of no fixed dimensionality, or one with
/// more than one row axis.
fn check_data_column_axes(
    header: &TiledStManHeader,
    column: &ColumnDescContents,
) -> Result<(), StorageError> {
    let refusal = match column.nrdim {
        0 => "a scalar data column; scalar tiled data is not supported",
        nrdim if nrdim < 0 => "a data column with no fixed dimensionality, which is not supported",
        nrdim if i64::from(header.nrdim) != i64::from(nrdim) + 1 => {
            "more than one row axis for its cells, which is not supported"
        }
        _ => return Ok(()),
    };
    Err(StorageError::FormatMismatch(format!(
        "TiledDataStMan hypercolumn {} ({} axes) has, in '{}', {refusal}",
        header.hypercolumn_name, header.nrdim, column.col_name
    )))
}

/// Returns the classified [`TileColumns`] for `bound_cols` and the index of
/// `target_desc_idx` within `bound_cols`.
pub(super) fn column_target<'h>(
    variant: &TiledVariant,
    header: Cow<'h, TiledStManHeader>,
    table_desc: &TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
    target_desc_idx: usize,
    (dm_seq_nr, selected_rows): (u32, &[usize]),
) -> Result<(TileColumns<'h>, usize), StorageError> {
    let Some(bound_col_idx) = bound_cols
        .iter()
        .position(|(desc_idx, _)| *desc_idx == target_desc_idx)
    else {
        return Err(StorageError::FormatMismatch(format!(
            "tiled column desc index {target_desc_idx} not bound to data manager {dm_seq_nr}"
        )));
    };
    let bound: Vec<&ColumnDescContents> = bound_cols
        .iter()
        .map(|(desc_idx, _)| {
            table_desc.columns.get(*desc_idx).ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "tiled column desc index {desc_idx} out of range for table description ({} columns)",
                    table_desc.columns.len()
                ))
            })
        })
        .collect::<Result<_, _>>()?;
    let tiles = tile_columns(
        variant,
        header,
        &bound,
        table_desc,
        rows_reached(selected_rows),
    )?;
    Ok((tiles, bound_col_idx))
}

/// The tile header a read of the column at `target_desc_idx` lays its tiles
/// out by, and that column's index among the tile columns, for a manager
/// whose bound columns are `bound_cols`.
/// `selected_rows` are the rows the read reaches.
pub(super) fn tile_target<'h>(
    variant: &TiledVariant,
    header: Cow<'h, TiledStManHeader>,
    table_desc: &TableDescContents,
    bound_cols: &[(usize, &PlainColumnEntry)],
    target_desc_idx: usize,
    (dm_seq_nr, selected_rows): (u32, &[usize]),
) -> Result<(Cow<'h, TiledStManHeader>, usize), StorageError> {
    let (tiles, bound_col_idx) = column_target(
        variant,
        header,
        table_desc,
        bound_cols,
        target_desc_idx,
        (dm_seq_nr, selected_rows),
    )?;
    match tiles.roles[bound_col_idx] {
        TiledColumnRole::Data(tile) => Ok((tiles.header, tile)),
        TiledColumnRole::Coord { .. } | TiledColumnRole::Id => {
            let col_name = table_desc
                .columns
                .get(target_desc_idx)
                .map_or("<unknown>", |desc| desc.col_name.as_str());
            Err(StorageError::FormatMismatch(format!(
                "column '{col_name}' is a {} id or coordinate column, not a tiled data column",
                variant.manager_name()
            )))
        }
    }
}

fn sort_tile_order(mut order: Vec<usize>, types: &[CasacoreDataType]) -> Vec<usize> {
    // casacore's descending sort: by size, ties in descending list position.
    order.reverse();
    order.sort_by_key(|&column| Reverse(tile_pixel_size(types[column])));
    order
}

/// The bound columns a tiled manager's tiles hold, as positions in binding
/// order, listed in tile order.
///
/// `names` and `types` are the bound columns in binding order; `hypercolumn`
/// names the manager's hypercolumn, whose definition, if the table has one,
/// is a field of `private_keywords`.
pub(super) fn tile_order(
    hypercolumn: &str,
    names: &[&str],
    types: &[CasacoreDataType],
    private_keywords: &RecordValue,
) -> Result<Vec<usize>, StorageError> {
    if names.len() != types.len() {
        return Err(StorageError::FormatMismatch(format!(
            "hypercolumn {hypercolumn} column count ({}) disagrees with type count ({})",
            names.len(),
            types.len()
        )));
    }
    let order =
        match hypercolumn_definition(hypercolumn, private_keywords)? {
            Some(def) => {
                let mut order = Vec::with_capacity(def.data.len());
                for name in &def.data {
                    let pos = names.iter().position(|bound| bound == name).ok_or_else(|| {
                    StorageError::FormatMismatch(format!(
                        "hypercolumn {hypercolumn} data column '{name}' is not bound to its \
                         tiled manager"
                    ))
                })?;
                    if order.contains(&pos) {
                        return Err(StorageError::FormatMismatch(format!(
                            "hypercolumn {hypercolumn} lists data column '{name}' more than once"
                        )));
                    }
                    order.push(pos);
                }
                order
            }
            None => (0..names.len()).collect(),
        };
    Ok(sort_tile_order(order, types))
}

/// The bucket size of a tile laid out over the tile columns `order` (from
/// [`tile_order`]) of the bound columns of `types`, and each bound column's
/// offset in it. Writers build tiles from bound columns with it.
pub(super) fn bound_tile_layout(
    types: &[CasacoreDataType],
    order: &[usize],
    tile_shape: &[usize],
) -> Result<(usize, Vec<usize>), StorageError> {
    if tile_shape.contains(&0) {
        return Err(StorageError::FormatMismatch(format!(
            "tile shape {tile_shape:?} must have positive extents"
        )));
    }
    let tile_types: Vec<CasacoreDataType> = order
        .iter()
        .map(|&column| {
            types.get(column).copied().ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "tile column index {column} out of bounds for {} bound columns",
                    types.len()
                ))
            })
        })
        .collect::<Result<_, _>>()?;
    let (bucket_size, tile_offsets) = checked_tile_layout(&tile_types, tile_shape)?;
    let mut offsets = vec![0; types.len()];
    for (tile, &column) in order.iter().enumerate() {
        offsets[column] = tile_offsets[tile];
    }
    Ok((bucket_size, offsets))
}

/// The tile order of the columns a casa-rs writer stores in one tiled
/// manager of hypercolumn `hypercolumn`, refusing a column the tiles would
/// not hold: casa-rs writes no id or coordinate columns.
pub(super) fn writer_tile_order(
    hypercolumn: &str,
    col_descs: &[ColumnDescContents],
    types: &[CasacoreDataType],
    private_keywords: &RecordValue,
) -> Result<Vec<usize>, StorageError> {
    let names: Vec<&str> = col_descs
        .iter()
        .map(|desc| desc.col_name.as_str())
        .collect();
    let order = tile_order(hypercolumn, &names, types, private_keywords)?;
    if let Some(column) = (0..names.len()).find(|column| !order.contains(column)) {
        return Err(StorageError::FormatMismatch(format!(
            "cannot write column '{}': it is an id or coordinate column of hypercolumn \
             {hypercolumn}",
            names[column]
        )));
    }
    Ok(order)
}

fn hypercolumn_string_array(
    definition: &RecordValue,
    hypercolumn: &str,
    field: &str,
    required: bool,
) -> Result<Vec<String>, StorageError> {
    match definition.get(field) {
        None if !required => Ok(Vec::new()),
        Some(Value::Array(ArrayValue::String(names))) => Ok(names.iter().cloned().collect()),
        _ => Err(StorageError::FormatMismatch(format!(
            "hypercolumn {hypercolumn} definition has invalid or missing '{field}' column names"
        ))),
    }
}

fn hypercolumn_definition(
    hypercolumn: &str,
    private_keywords: &RecordValue,
) -> Result<Option<HypercolumnDef>, StorageError> {
    let Some(definition) = private_keywords.get(&format!("{HYPERCOLUMN_PREFIX}{hypercolumn}"))
    else {
        return Ok(None);
    };
    let Value::Record(definition) = definition else {
        return Err(StorageError::FormatMismatch(format!(
            "hypercolumn {hypercolumn} definition is not a record"
        )));
    };
    Ok(Some(HypercolumnDef {
        data: hypercolumn_string_array(definition, hypercolumn, "data", true)?,
        coord: hypercolumn_string_array(definition, hypercolumn, "coord", false)?,
        id: hypercolumn_string_array(definition, hypercolumn, "id", false)?,
    }))
}

/// casacore's `tilePixelSize`: a pixel's canonical size, 0 for Bool.
fn tile_pixel_size(data_type: CasacoreDataType) -> usize {
    match data_type {
        CasacoreDataType::TpBool => 0,
        other => tile_element_size(other),
    }
}

#[cfg(test)]
mod tests {
    use casa_core::{RecordField, ScalarValue};
    use ndarray::Array1;

    use super::*;
    use crate::storage::tiled_stman::TsmCubeInfo;

    fn column(name: &str, data_type: CasacoreDataType, nrdim: i32) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.to_string(),
            comment: String::new(),
            data_manager_type: "TiledDataStMan".to_string(),
            data_manager_group: "TiledData".to_string(),
            data_type,
            option: 0,
            nrdim,
            shape: Vec::new(),
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: nrdim > 0,
            primitive_type: None,
        }
    }

    fn strings(names: &[&str]) -> Value {
        Value::Array(ArrayValue::String(
            Array1::from_vec(names.iter().map(|name| name.to_string()).collect()).into_dyn(),
        ))
    }

    /// A table description defining hypercolumn `TiledData` with data
    /// columns `data`, coord columns `coord`, and id columns `id`, as
    /// `TableDesc::defineHypercolumn` stores it.
    fn defining_with_coord(
        hypercolumn: &str,
        ndim: u32,
        data: &[&str],
        coord: &[&str],
        id: &[&str],
    ) -> TableDescContents {
        let definition = RecordValue::new(vec![
            RecordField::new("ndim", Value::Scalar(ScalarValue::UInt32(ndim))),
            RecordField::new("data", strings(data)),
            RecordField::new("coord", strings(coord)),
            RecordField::new("id", strings(id)),
        ]);
        TableDescContents {
            name: String::new(),
            version: String::new(),
            comment: String::new(),
            table_keywords: RecordValue::default(),
            private_keywords: RecordValue::new(vec![RecordField::new(
                format!("{HYPERCOLUMN_PREFIX}{hypercolumn}"),
                Value::Record(definition),
            )]),
            columns: Vec::new(),
        }
    }

    fn defining(data: &[&str], id: &[&str]) -> TableDescContents {
        defining_with_coord("TiledData", 3, data, &[], id)
    }

    fn undefined() -> TableDescContents {
        TableDescContents {
            private_keywords: RecordValue::default(),
            ..defining(&[], &[])
        }
    }

    fn header(types: &[CasacoreDataType]) -> TiledStManHeader {
        TiledStManHeader {
            big_endian: false,
            seq_nr: 0,
            nrrow: 2,
            col_data_types: types.to_vec(),
            hypercolumn_name: "TiledData".into(),
            max_cache_size: 0,
            nrdim: 3,
            files: Vec::new(),
            cubes: vec![TsmCubeInfo {
                values: RecordValue::default(),
                extensible: false,
                cube_shape: vec![2, 3, 2],
                tile_shape: vec![2, 3, 1],
                file_seq_nr: 0,
                file_offset: 0,
            }],
        }
    }

    const DATA: TiledVariant = TiledVariant::Data {
        nrrow_last: 0,
        row_map: Vec::new(),
        cube_map: Vec::new(),
        pos_map: Vec::new(),
    };

    #[test]
    fn id_columns_leave_the_tiles_and_data_columns_sort_by_pixel_size() {
        let bound = [
            column("flag", CasacoreDataType::TpBool, 2),
            column("id", CasacoreDataType::TpInt, 0),
            column("weight", CasacoreDataType::TpFloat, 2),
            column("data", CasacoreDataType::TpComplex, 2),
            column("count", CasacoreDataType::TpInt, 2),
        ];
        let types: Vec<_> = bound.iter().map(|desc| desc.data_type).collect();
        let bound: Vec<_> = bound.iter().collect();
        let desc = defining(&["flag", "weight", "data", "count"], &["id"]);
        let header = header(&types);
        let columns =
            tile_columns(&DATA, Cow::Borrowed(&header), &bound, &desc, 2).expect("tile columns");

        // Complex, then the two 4-byte columns in descending definition
        // position (count after weight in it), then Bool.
        assert_eq!(
            columns.roles,
            [
                TiledColumnRole::Data(3),
                TiledColumnRole::Id,
                TiledColumnRole::Data(2),
                TiledColumnRole::Data(0),
                TiledColumnRole::Data(1),
            ]
        );
        assert_eq!(
            columns.header.col_data_types,
            [
                CasacoreDataType::TpComplex,
                CasacoreDataType::TpInt,
                CasacoreDataType::TpFloat,
                CasacoreDataType::TpBool,
            ]
        );
    }

    /// The two layouts Fable measured with casacore 3.7.1 on #756.
    #[test]
    fn equal_sizes_take_descending_definition_position_as_casacore_lays_them_out() {
        let float = CasacoreDataType::TpFloat;
        let order = |data: &[&str], names: &[&str], types: &[CasacoreDataType]| {
            tile_order(
                "TiledData",
                names,
                types,
                &defining(data, &[]).private_keywords,
            )
            .expect("order")
        };
        // Binding a, b; definition a, b: casacore's tile is b, a.
        assert_eq!(order(&["a", "b"], &["a", "b"], &[float, float]), [1, 0]);
        // Binding a, b, c, d (Float, Float, Complex, Int); definition
        // b, a, d, c: casacore's tile is c, d, a, b.
        let types = [
            float,
            float,
            CasacoreDataType::TpComplex,
            CasacoreDataType::TpInt,
        ];
        assert_eq!(
            order(&["b", "a", "d", "c"], &["a", "b", "c", "d"], &types),
            [2, 3, 0, 1]
        );
    }

    #[test]
    fn without_a_definition_equal_sizes_take_descending_binding_position() {
        let names = ["a", "b", "flag", "c"];
        let types = [
            CasacoreDataType::TpFloat,
            CasacoreDataType::TpFloat,
            CasacoreDataType::TpBool,
            CasacoreDataType::TpDouble,
        ];
        assert_eq!(
            tile_order("TiledData", &names, &types, &undefined().private_keywords).expect("order"),
            [3, 1, 0, 2]
        );
    }

    /// A field of a values record does not make a data column an id column:
    /// the definition decides.
    /// #755: the other managers take the same split and order. A
    /// TiledShapeStMan's coordinate column stays out of its tiles, and its
    /// data columns sort as a TiledDataStMan's do; an empty manager earlier
    /// casa-rs wrote, with no column types and no hypercube, lays out
    /// nothing.
    #[test]
    fn every_tiled_manager_takes_casacores_split_and_order() {
        let shape = TiledVariant::Shape {
            default_tile_shape: Vec::new(),
            nr_used_row_map: 0,
            row_map: Vec::new(),
            cube_map: Vec::new(),
            pos_map: Vec::new(),
        };
        let bound = [
            column("flag", CasacoreDataType::TpBool, 2),
            column("freq", CasacoreDataType::TpDouble, 1),
            column("data", CasacoreDataType::TpComplex, 2),
        ];
        let refs: Vec<&ColumnDescContents> = bound.iter().collect();
        let types = [
            CasacoreDataType::TpBool,
            CasacoreDataType::TpDouble,
            CasacoreDataType::TpComplex,
        ];
        let desc = defining_with_coord("TiledData", 3, &["flag", "data"], &["", "freq", ""], &[]);
        let tiles =
            tile_columns(&shape, Cow::Owned(header(&types)), &refs, &desc, 2).expect("tiles");
        assert_eq!(
            tiles.roles,
            [
                TiledColumnRole::Data(1),
                TiledColumnRole::Coord { axis: 1 },
                TiledColumnRole::Data(0),
            ]
        );
        assert_eq!(
            tiles.header.col_data_types,
            [CasacoreDataType::TpComplex, CasacoreDataType::TpBool]
        );

        // #764 review: the empty form takes the bound columns' types, and is
        // refused once it claims rows or is read at one.
        let empty = TiledStManHeader {
            nrrow: 0,
            col_data_types: Vec::new(),
            cubes: Vec::new(),
            ..header(&[])
        };
        let tiles =
            tile_columns(&shape, Cow::Borrowed(&empty), &refs, &undefined(), 0).expect("tiles");
        assert_eq!(
            tiles.roles,
            [
                TiledColumnRole::Data(0),
                TiledColumnRole::Data(1),
                TiledColumnRole::Data(2),
            ]
        );
        assert_eq!(tiles.header.col_data_types, types);
        assert!(tile_columns(&shape, Cow::Borrowed(&empty), &refs, &undefined(), 1).is_err());
        let claiming = TiledStManHeader {
            nrrow: 3,
            ..empty.clone()
        };
        assert!(tile_columns(&shape, Cow::Borrowed(&claiming), &refs, &undefined(), 0).is_err());
    }

    #[test]
    fn coordinate_roles_validate_across_variants_and_reject_invalid_definitions() {
        let shape = TiledVariant::Shape {
            default_tile_shape: Vec::new(),
            nr_used_row_map: 0,
            row_map: Vec::new(),
            cube_map: Vec::new(),
            pos_map: Vec::new(),
        };
        let col_variant = TiledVariant::Column {
            default_tile_shape: Vec::new(),
        };
        let cell_variant = TiledVariant::Cell {
            default_tile_shape: Vec::new(),
        };
        let bound = [
            column("data", CasacoreDataType::TpComplex, 2),
            column("pol", CasacoreDataType::TpInt, 1),
            column("freq", CasacoreDataType::TpDouble, 1),
            column("time", CasacoreDataType::TpDouble, 0),
        ];
        let refs: Vec<&ColumnDescContents> = bound.iter().collect();
        let types = [
            CasacoreDataType::TpComplex,
            CasacoreDataType::TpInt,
            CasacoreDataType::TpDouble,
            CasacoreDataType::TpDouble,
        ];
        // Valid vector + scalar coords on Column, Shape, and Data (even with
        // an extra unbound coordinate name on another axis slot? No, all 3 axes
        // valid here; test empty "" slot and unbound coord below).
        let desc = defining_with_coord("TiledData", 3, &["data"], &["pol", "freq", "time"], &[]);
        for variant in [&col_variant, &shape, &DATA] {
            let tiles = tile_columns(variant, Cow::Owned(header(&types)), &refs, &desc, 2)
                .expect("coord roles");
            assert_eq!(
                tiles.roles,
                [
                    TiledColumnRole::Data(0),
                    TiledColumnRole::Coord { axis: 0 },
                    TiledColumnRole::Coord { axis: 1 },
                    TiledColumnRole::Coord { axis: 2 },
                ]
            );
        }

        // Empty "" slots and an unbound coordinate column are allowed.
        let partial = [
            column("data", CasacoreDataType::TpFloat, 2),
            column("freq", CasacoreDataType::TpDouble, 1),
            column("time", CasacoreDataType::TpDouble, 0),
        ];
        let partial_refs: Vec<&ColumnDescContents> = partial.iter().collect();
        let partial_types = [
            CasacoreDataType::TpFloat,
            CasacoreDataType::TpDouble,
            CasacoreDataType::TpDouble,
        ];
        let desc_unbound =
            defining_with_coord("TiledData", 3, &["data"], &["", "freq", "time"], &[]);
        let tiles = tile_columns(
            &shape,
            Cow::Owned(header(&partial_types)),
            &partial_refs,
            &desc_unbound,
            2,
        )
        .expect("empty slot + unbound allowed");
        assert_eq!(
            tiles.roles,
            [
                TiledColumnRole::Data(0),
                TiledColumnRole::Coord { axis: 1 },
                TiledColumnRole::Coord { axis: 2 },
            ]
        );
        let desc_extra_unbound = defining_with_coord(
            "TiledData",
            3,
            &["data"],
            &["missing_pol", "freq", "time"],
            &[],
        );
        assert!(
            tile_columns(
                &shape,
                Cow::Owned(header(&partial_types)),
                &partial_refs,
                &desc_extra_unbound,
                2,
            )
            .is_ok()
        );

        // Cell variant allows vector coordinates on both cell axes (nrdim=2).
        let mut cell_hdr = header(&partial_types[..3]);
        cell_hdr.nrdim = 2;
        cell_hdr.cubes[0].cube_shape = vec![2, 3];
        cell_hdr.cubes[0].tile_shape = vec![2, 2];
        let cell_bound = [
            column("data", CasacoreDataType::TpFloat, 2),
            column("pol", CasacoreDataType::TpInt, 1),
            column("freq", CasacoreDataType::TpDouble, 1),
        ];
        let cell_refs: Vec<&ColumnDescContents> = cell_bound.iter().collect();
        let cell_desc = defining_with_coord("TiledData", 2, &["data"], &["pol", "freq"], &[]);
        let cell_tiles = tile_columns(
            &cell_variant,
            Cow::Owned(cell_hdr.clone()),
            &cell_refs,
            &cell_desc,
            2,
        )
        .expect("cell vector coords");
        assert_eq!(
            cell_tiles.roles,
            [
                TiledColumnRole::Data(0),
                TiledColumnRole::Coord { axis: 0 },
                TiledColumnRole::Coord { axis: 1 },
            ]
        );

        // Unlisted bound column is refused.
        let unlisted_desc = defining_with_coord("TiledData", 3, &["data"], &["", "", "time"], &[]);
        assert!(
            tile_columns(
                &shape,
                Cow::Owned(header(&partial_types)),
                &partial_refs,
                &unlisted_desc,
                2,
            )
            .is_err()
        );

        // Id column outside TiledDataStMan is refused.
        let id_bound = [
            column("data", CasacoreDataType::TpFloat, 2),
            column("id", CasacoreDataType::TpInt, 0),
        ];
        let id_refs: Vec<&ColumnDescContents> = id_bound.iter().collect();
        let id_types = [CasacoreDataType::TpFloat, CasacoreDataType::TpInt];
        let id_desc = defining(&["data"], &["id"]);
        for variant in [&col_variant, &shape, &cell_variant] {
            assert!(
                tile_columns(
                    variant,
                    Cow::Owned(header(&id_types)),
                    &id_refs,
                    &id_desc,
                    2
                )
                .is_err()
            );
        }

        // Scalar coord on TiledCellStMan or on a cell axis is refused.
        let scalar_on_cell_bound = [
            column("data", CasacoreDataType::TpFloat, 2),
            column("time", CasacoreDataType::TpDouble, 0),
        ];
        let scalar_on_cell_refs: Vec<&ColumnDescContents> = scalar_on_cell_bound.iter().collect();
        let scalar_on_cell_types = [CasacoreDataType::TpFloat, CasacoreDataType::TpDouble];
        let scalar_cell_desc = defining_with_coord("TiledData", 2, &["data"], &["", "time"], &[]);
        let mut cell_hdr2 = header(&scalar_on_cell_types);
        cell_hdr2.nrdim = 2;
        assert!(
            tile_columns(
                &cell_variant,
                Cow::Owned(cell_hdr2),
                &scalar_on_cell_refs,
                &scalar_cell_desc,
                2,
            )
            .is_err()
        );
        let scalar_axis0_desc =
            defining_with_coord("TiledData", 3, &["data"], &["time", "", ""], &[]);
        assert!(
            tile_columns(
                &shape,
                Cow::Owned(header(&scalar_on_cell_types)),
                &scalar_on_cell_refs,
                &scalar_axis0_desc,
                2,
            )
            .is_err()
        );

        // Array coord on row axis is refused.
        let array_row_bound = [
            column("data", CasacoreDataType::TpFloat, 2),
            column("freq", CasacoreDataType::TpDouble, 1),
        ];
        let array_row_refs: Vec<&ColumnDescContents> = array_row_bound.iter().collect();
        let array_row_types = [CasacoreDataType::TpFloat, CasacoreDataType::TpDouble];
        let array_row_desc = defining_with_coord("TiledData", 3, &["data"], &["", "", "freq"], &[]);
        assert!(
            tile_columns(
                &shape,
                Cow::Owned(header(&array_row_types)),
                &array_row_refs,
                &array_row_desc,
                2,
            )
            .is_err()
        );
    }

    #[test]
    fn a_values_field_named_like_a_data_column_leaves_it_in_the_tiles() {
        let a = column("a", CasacoreDataType::TpFloat, 2);
        let mut header = header(&[CasacoreDataType::TpFloat]);
        header.cubes[0].values = RecordValue::new(vec![RecordField::new(
            "a",
            Value::Scalar(ScalarValue::Float32(77.0)),
        )]);
        let tiles = tile_columns(
            &DATA,
            Cow::Borrowed(&header),
            &[&a],
            &defining(&["a"], &[]),
            2,
        )
        .expect("tiles");
        assert_eq!(tiles.roles, [TiledColumnRole::Data(0)]);
    }

    #[test]
    fn a_definition_naming_an_unbound_data_column_is_refused() {
        let desc = defining(&["data", "missing"], &[]);
        let types = [CasacoreDataType::TpFloat];
        assert!(tile_order("TiledData", &["data"], &types, &desc.private_keywords).is_err());
    }

    #[test]
    fn a_binding_that_disagrees_with_the_header_is_refused() {
        let header = header(&[CasacoreDataType::TpFloat]);
        let data = column("data", CasacoreDataType::TpFloat, 2);
        let id = column("id", CasacoreDataType::TpInt, 0);
        assert!(
            tile_columns(
                &DATA,
                Cow::Borrowed(&header),
                &[&data, &id],
                &undefined(),
                2
            )
            .is_err()
        );
    }

    #[test]
    fn data_columns_with_other_than_one_row_axis_are_refused() {
        // Three hypercube axes: one-dimensional cells leave two row axes,
        // and a scalar column three.
        let header = header(&[CasacoreDataType::TpFloat]);
        let desc = undefined();
        for nrdim in [1, 0, -1] {
            let data = column("data", CasacoreDataType::TpFloat, nrdim);
            assert!(
                tile_columns(&DATA, Cow::Borrowed(&header), &[&data], &desc, 2).is_err(),
                "rank {nrdim}"
            );
        }
        let data = column("data", CasacoreDataType::TpFloat, 2);
        let tiles =
            tile_columns(&DATA, Cow::Borrowed(&header), &[&data], &desc, 2).expect("one row axis");
        assert!(
            matches!(tiles.header, Cow::Borrowed(_)),
            "an identity order borrows"
        );
    }

    #[test]
    fn rows_reached_saturates_on_usize_max_and_still_rejects_empty_legacy_headers() {
        assert_eq!(rows_reached(&[]), 0);
        assert_eq!(rows_reached(&[0]), 1);
        assert_eq!(rows_reached(&[usize::MAX]), usize::MAX);

        let shape = TiledVariant::Shape {
            default_tile_shape: Vec::new(),
            nr_used_row_map: 0,
            row_map: Vec::new(),
            cube_map: Vec::new(),
            pos_map: Vec::new(),
        };
        let empty = TiledStManHeader {
            nrrow: 0,
            col_data_types: Vec::new(),
            cubes: Vec::new(),
            ..header(&[])
        };
        let data = column("data", CasacoreDataType::TpFloat, 2);
        assert!(
            tile_columns(
                &shape,
                Cow::Borrowed(&empty),
                &[&data],
                &undefined(),
                rows_reached(&[usize::MAX]),
            )
            .is_err()
        );
    }

    #[test]
    fn check_data_column_axes_handles_i32_max_and_high_u32_without_overflow() {
        let mut hdr = header(&[CasacoreDataType::TpFloat]);
        let col_max = column("data", CasacoreDataType::TpFloat, i32::MAX);
        assert!(tile_columns(&DATA, Cow::Borrowed(&hdr), &[&col_max], &undefined(), 1).is_err());

        hdr.nrdim = (i32::MAX as u32) + 2;
        let col_2d = column("data", CasacoreDataType::TpFloat, 2);
        assert!(tile_columns(&DATA, Cow::Borrowed(&hdr), &[&col_2d], &undefined(), 1).is_err());
    }

    #[test]
    fn column_target_tile_order_and_bound_tile_layout_reject_corrupt_inputs() {
        let hdr = header(&[CasacoreDataType::TpFloat]);
        let entry = PlainColumnEntry {
            original_name: "data".into(),
            dm_seq_nr: 0,
            is_array: true,
        };
        // Out-of-bounds descriptor index in bound_cols returns Err instead of panicking.
        assert!(
            column_target(
                &DATA,
                Cow::Borrowed(&hdr),
                &undefined(),
                &[(99, &entry)],
                99,
                (0, &[0]),
            )
            .is_err()
        );

        // tile_order rejects length mismatch and duplicate data column names.
        let desc_dup = defining(&["a", "a"], &[]);
        assert!(
            tile_order(
                "TiledData",
                &["a"],
                &[CasacoreDataType::TpFloat, CasacoreDataType::TpFloat],
                &undefined().private_keywords,
            )
            .is_err()
        );
        assert!(
            tile_order(
                "TiledData",
                &["a"],
                &[CasacoreDataType::TpFloat],
                &desc_dup.private_keywords,
            )
            .is_err()
        );

        // bound_tile_layout rejects zero tile extents, overflow, unsupported types, and OOB order.
        assert!(bound_tile_layout(&[CasacoreDataType::TpFloat], &[0], &[2, 0]).is_err());
        assert!(bound_tile_layout(&[CasacoreDataType::TpFloat], &[0], &[usize::MAX, 2]).is_err());
        assert!(bound_tile_layout(&[CasacoreDataType::TpString], &[0], &[2, 2]).is_err());
        assert!(bound_tile_layout(&[CasacoreDataType::TpFloat], &[5], &[2, 2]).is_err());

        // Vector coordinate column with corrupt is_array=true && nrdim=0 is refused.
        let mut bad_coord = column("freq", CasacoreDataType::TpDouble, 0);
        bad_coord.is_array = true;
        let data = column("data", CasacoreDataType::TpFloat, 2);
        let desc = defining_with_coord("TiledData", 3, &["data"], &["", "freq", ""], &[]);
        let hdr2 = header(&[CasacoreDataType::TpFloat, CasacoreDataType::TpDouble]);
        assert!(tile_columns(&DATA, Cow::Borrowed(&hdr2), &[&data, &bad_coord], &desc, 1).is_err());
    }
}
