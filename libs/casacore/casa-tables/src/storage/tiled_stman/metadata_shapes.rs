// SPDX-License-Identifier: LGPL-3.0-or-later
//! Array shapes, definedness and packed whole-cell reads using retained headers.
use super::*;
use ndarray::{ArrayD, IxDyn, ShapeBuilder};

pub(crate) struct Packed2DSelection<'a> {
    pub(crate) rows: &'a [usize],
    pub(crate) widen_complex: bool,
}

impl TiledReadMetadata {
    /// Read uniformly shaped cells into a single Fortran-order column.
    /// Determine eligibility from the shape map before reading tile data.
    pub(crate) fn load_uniform_2d(
        &self,
        path: &Path,
        seq_nr: u32,
        bound: &[&ColumnDescContents],
        table_desc: &TableDescContents,
        bound_index: usize,
        selection: Packed2DSelection<'_>,
    ) -> Result<Option<ArrayValue>, StorageError> {
        let Packed2DSelection {
            rows,
            widen_complex,
        } = selection;
        let read = self.header(seq_nr)?;
        let TiledVariant::Shape {
            nr_used_row_map,
            row_map,
            cube_map,
            pos_map,
            ..
        } = &read.variant
        else {
            return Ok(None);
        };
        let tiles = tile_columns(
            &read.variant,
            Cow::Borrowed(&read.header),
            bound,
            table_desc,
            rows_reached(rows),
        )?;
        let Some(TiledColumnRole::Data(target)) = tiles.roles.get(bound_index).copied() else {
            return Ok(None);
        };
        let header = &tiles.header;
        let mapping = ShapeRowMapping {
            nr_used_row_map: *nr_used_row_map,
            row_map,
            cube_map,
            pos_map,
        };
        let Some([axis0, channels]) = uniform_shape_2d(header, &mapping, rows)? else {
            return Ok(None);
        };
        let Some(&dt) = header.col_data_types.get(target) else {
            return Ok(None);
        };
        if !matches!(
            dt,
            CasacoreDataType::TpBool | CasacoreDataType::TpFloat | CasacoreDataType::TpComplex
        ) {
            return Ok(None);
        }
        let Some(&col_desc) = bound.get(bound_index) else {
            return Ok(None);
        };
        let shape = [axis0, channels, rows.len()];
        // The first read benefits from coalesced streaming. A later sparse
        // read can warm the shared tiles when the caller revisits this manager.
        let reuse_sparse_tiles = read.packed_read_seen.set(()).is_err();
        macro_rules! read_column {
            ($dest:ident, $value:ident) => {{
                let mut values = Vec::new();
                let filled = fill_tiled_column_rows_shape_variant_2d_channel_range_typed(
                    path,
                    seq_nr,
                    header,
                    target,
                    col_desc,
                    dt,
                    tile_element_size(dt),
                    rows,
                    &mapping,
                    0,
                    channels,
                    SelectedArray2DCellsMut::$dest(&mut values),
                    widen_complex,
                    reuse_sparse_tiles,
                )?;
                if filled.is_none() {
                    return Ok(None);
                }
                let array = ArrayD::from_shape_vec(IxDyn(&shape).f(), values)
                    .map_err(|error| StorageError::FormatMismatch(error.to_string()))?;
                Ok(Some(ArrayValue::$value(array)))
            }};
        }
        match dt {
            CasacoreDataType::TpBool => read_column!(RowChannelBool, Bool),
            CasacoreDataType::TpFloat => read_column!(RowChannelFloat32, Float32),
            CasacoreDataType::TpComplex if widen_complex => read_column!(Complex64, Complex64),
            CasacoreDataType::TpComplex => read_column!(RowChannelComplex32, Complex32),
            _ => Ok(None),
        }
    }

    pub(crate) fn array_shapes(
        &self,
        dm_seq_nr: u32,
        bound: &[&ColumnDescContents],
        table_desc: &super::super::table_control::TableDescContents,
        column: usize,
        rows: &[usize],
    ) -> Result<Vec<Option<Vec<usize>>>, StorageError> {
        let read = self.header(dm_seq_nr)?;
        let tiles = tile_columns(
            &read.variant,
            std::borrow::Cow::Borrowed(&read.header),
            bound,
            table_desc,
            rows_reached(rows),
        )?;
        let role = tiles.roles.get(column).copied().ok_or_else(|| {
            StorageError::FormatMismatch("tiled shape column index is out of range".to_string())
        })?;
        let header = tiles.header.as_ref();
        let col_desc = bound[column];
        rows.iter()
            .map(|&row| match role {
                TiledColumnRole::Id => Err(StorageError::FormatMismatch(
                    "hypercube shape request is not an array".to_string(),
                )),
                TiledColumnRole::Coord { axis } => {
                    if !col_desc.is_array {
                        return Err(StorageError::FormatMismatch(
                            "hypercube shape request is not an array".to_string(),
                        ));
                    }
                    let Some((cube_index, _)) = row_location(&read.variant, header, row)? else {
                        return Ok(None);
                    };
                    let Some(cube) = header.cubes.get(cube_index) else {
                        return Ok(None);
                    };
                    Ok(coord_columns::validate_coord_array(cube, col_desc, axis)?
                        .map(|array| array.shape().to_vec()))
                }
                TiledColumnRole::Data(_) => {
                    let Some((cube_index, position)) = row_location(&read.variant, header, row)?
                    else {
                        return Ok(None);
                    };
                    let Some(cube) = header.cubes.get(cube_index) else {
                        return Ok(None);
                    };
                    if cube.file_seq_nr < 0 || cube.cube_shape.is_empty() {
                        return Ok(None);
                    }
                    if matches!(read.variant, TiledVariant::Cell { .. }) {
                        Ok(Some(cube.cube_shape.clone()))
                    } else {
                        let rank = cube.cube_shape.len() - 1;
                        if position >= cube.cube_shape[rank] {
                            return Ok(None);
                        }
                        Ok(Some(cube.cube_shape[..rank].to_vec()))
                    }
                }
            })
            .collect()
    }
}

pub(super) fn uniform_shape_2d(
    header: &TiledStManHeader,
    mapping: &ShapeRowMapping<'_>,
    rows: &[usize],
) -> Result<Option<[usize; 2]>, StorageError> {
    let mut uniform = None;
    for &row in rows {
        let Some((cube_index, position)) = shape_row_location(header, mapping, row)? else {
            return Ok(None);
        };
        let cube = &header.cubes[cube_index];
        let &[axis0, channels, cube_rows] = cube.cube_shape.as_slice() else {
            return Ok(None);
        };
        if cube.file_seq_nr < 0 || axis0 == 0 || channels == 0 || position >= cube_rows {
            return Ok(None);
        }
        let shape = [axis0, channels];
        if uniform.is_some_and(|expected| shape != expected) {
            return Ok(None);
        }
        uniform = Some(shape);
    }
    Ok(uniform)
}

pub(super) fn row_location(
    variant: &TiledVariant,
    header: &TiledStManHeader,
    row: usize,
) -> Result<Option<(usize, usize)>, StorageError> {
    match variant {
        TiledVariant::Column { .. } => {
            let Some(cube) = header.cubes.first() else {
                return Ok(None);
            };
            if cube.file_seq_nr < 0 {
                return Ok(None);
            }
            let Some(&cube_rows) = cube.cube_shape.last() else {
                return Ok(None);
            };
            if row >= cube_rows {
                return Ok(None);
            }
            Ok(Some((0, row)))
        }
        TiledVariant::Cell { .. } => {
            let Some(cube) = header.cubes.get(row) else {
                return Ok(None);
            };
            if cube.file_seq_nr < 0 || cube.cube_shape.is_empty() {
                return Ok(None);
            }
            Ok(Some((row, 0)))
        }
        TiledVariant::Shape {
            nr_used_row_map,
            row_map,
            cube_map,
            pos_map,
            ..
        } => shape_row_location(
            header,
            &ShapeRowMapping {
                nr_used_row_map: *nr_used_row_map,
                row_map,
                cube_map,
                pos_map,
            },
            row,
        ),
        TiledVariant::Data {
            row_map,
            cube_map,
            pos_map,
            ..
        } => data_row_location(header, row_map, cube_map, pos_map, row),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_cube(cube_shape: Vec<usize>, tile_shape: Vec<usize>, file_seq_nr: i32) -> TsmCubeInfo {
        TsmCubeInfo {
            values: RecordValue::default(),
            extensible: true,
            cube_shape,
            tile_shape,
            file_seq_nr,
            file_offset: 0,
        }
    }

    fn test_header(cubes: Vec<TsmCubeInfo>) -> TiledStManHeader {
        TiledStManHeader {
            big_endian: false,
            seq_nr: 0,
            nrrow: 4,
            col_data_types: vec![CasacoreDataType::TpFloat],
            hypercolumn_name: "DATA".into(),
            max_cache_size: 0,
            nrdim: 3,
            files: Vec::new(),
            cubes,
        }
    }

    #[test]
    fn row_location_rejects_empty_unbacked_and_unsorted_data_maps() {
        let col_variant = TiledVariant::Column {
            default_tile_shape: vec![2, 2, 1],
        };
        let empty_col = test_header(vec![test_cube(vec![], vec![], 0)]);
        assert_eq!(row_location(&col_variant, &empty_col, 0).unwrap(), None);
        let unbacked_col = test_header(vec![test_cube(vec![2, 2, 4], vec![2, 2, 1], -1)]);
        assert_eq!(row_location(&col_variant, &unbacked_col, 0).unwrap(), None);

        let cell_variant = TiledVariant::Cell {
            default_tile_shape: vec![2, 2],
        };
        let cell_hdr = test_header(vec![
            test_cube(vec![], vec![], 0),
            test_cube(vec![2, 2], vec![2, 2], -1),
            test_cube(vec![2, 2], vec![2, 2], 0),
        ]);
        assert_eq!(row_location(&cell_variant, &cell_hdr, 0).unwrap(), None);
        assert_eq!(row_location(&cell_variant, &cell_hdr, 1).unwrap(), None);
        assert_eq!(
            row_location(&cell_variant, &cell_hdr, 2).unwrap(),
            Some((2, 0))
        );

        // Non-monotonic row_map ([10, 10, 0, 20], row=5 -> chunk=2 where row_map[1]=10 > row_map[2]=0)
        // must fail cleanly instead of returning a bogus mapping or panicking.
        let unsorted_data = TiledVariant::Data {
            nrrow_last: 10,
            row_map: vec![10, 10, 0, 20],
            cube_map: vec![0, 0, 0, 0],
            pos_map: vec![0, 0, 0, 0],
        };
        let data_hdr = test_header(vec![test_cube(vec![2, 2, 4], vec![2, 2, 1], 0)]);
        assert!(row_location(&unsorted_data, &data_hdr, 5).is_err());

        let empty_data = TiledVariant::Data {
            nrrow_last: 4,
            row_map: vec![0],
            cube_map: vec![0],
            pos_map: vec![0],
        };
        let empty_data_hdr = test_header(vec![test_cube(vec![], vec![], 0)]);
        assert_eq!(row_location(&empty_data, &empty_data_hdr, 0).unwrap(), None);

        #[cfg(target_pointer_width = "64")]
        {
            let shape_variant = TiledVariant::Shape {
                default_tile_shape: vec![2, 2, 1],
                nr_used_row_map: 1,
                row_map: vec![3],
                cube_map: vec![1],
                pos_map: vec![3],
            };
            let shape_hdr = test_header(vec![
                test_cube(vec![], vec![], -1),
                test_cube(vec![2, 2, 4], vec![2, 2, 1], 0),
            ]);
            assert_eq!(
                row_location(&shape_variant, &shape_hdr, (u32::MAX as usize) + 1).unwrap(),
                None
            );
            assert_eq!(
                row_location(&shape_variant, &shape_hdr, usize::MAX).unwrap(),
                None
            );
        }
    }

    #[test]
    fn load_uniform_2d_does_not_poison_packed_read_seen_for_unsupported_type() {
        let dir = tempfile::tempdir().expect("tempdir");
        let hdr = TiledStManHeader {
            col_data_types: vec![CasacoreDataType::TpDouble],
            ..test_header(vec![
                test_cube(vec![], vec![], -1),
                test_cube(vec![2, 3, 2], vec![2, 3, 1], 0),
            ])
        };
        let variant = TiledVariant::Shape {
            default_tile_shape: vec![2, 3, 1],
            nr_used_row_map: 1,
            row_map: vec![1],
            cube_map: vec![1],
            pos_map: vec![1],
        };
        write_tiled_header(&dir.path().join("table.f0"), &variant, &hdr).expect("write hdr");
        let dm = DataManagerEntry {
            type_name: "TiledShapeStMan".into(),
            seq_nr: 0,
            data: Vec::new(),
        };
        let meta = TiledReadMetadata::open(dir.path(), &[dm]).expect("open metadata");
        let col = ColumnDescContents {
            class_name: String::new(),
            col_name: "DATA".into(),
            comment: String::new(),
            data_manager_type: "TiledShapeStMan".into(),
            data_manager_group: "DATA".into(),
            data_type: CasacoreDataType::TpDouble,
            option: 0,
            nrdim: 2,
            shape: Vec::new(),
            max_length: 0,
            scalar_default: Default::default(),
            keywords: RecordValue::default(),
            is_array: true,
            primitive_type: Some(PrimitiveType::Float64),
        };
        let table_desc = TableDescContents {
            name: String::new(),
            version: String::new(),
            comment: String::new(),
            table_keywords: RecordValue::default(),
            private_keywords: RecordValue::default(),
            columns: vec![col.clone()],
        };
        let loaded = meta
            .load_uniform_2d(
                dir.path(),
                0,
                &[&col],
                &table_desc,
                0,
                Packed2DSelection {
                    rows: &[0, 1],
                    widen_complex: false,
                },
            )
            .expect("unsupported dtype returns Ok(None)");
        assert!(loaded.is_none());
        assert!(
            meta.header(0)
                .expect("header")
                .packed_read_seen
                .get()
                .is_none(),
            "declined unsupported dtype must not set packed_read_seen"
        );
    }
}
