// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

/// casacore's write locks on the tables of a MeasurementSet that a save
/// rewrites in place, taken by `MeasurementSet::lock_tables_for_in_place_save`.
///
/// A table being created has no preexisting lock.
pub(super) struct InPlaceSaveLocks {
    pub(super) locks: Vec<(Option<SubtableId>, TableWriteLock)>,
    #[cfg(unix)]
    pub(super) yielded_reads: Vec<Option<SubtableId>>,
}

impl InPlaceSaveLocks {
    pub(super) fn for_table(&self, id: Option<SubtableId>) -> Option<&TableWriteLock> {
        self.locks
            .iter()
            .find(|(locked, _)| *locked == id)
            .map(|(_, lock)| lock)
    }

    /// Release the locks after the saves have published their changes.
    pub(super) fn release(self, ms: &mut MeasurementSet) -> MsResult<()> {
        #[cfg(unix)]
        let restore_result = restore_table_reads(ms, &self.yielded_reads);
        #[cfg(not(unix))]
        let restore_result = {
            let _ = ms;
            Ok(())
        };
        let mut release_result = Ok(());
        for (_, lock) in self.locks.into_iter().rev() {
            release_result = release_result.and(lock.release().map_err(MsError::from));
        }
        release_result.and(restore_result)
    }
}

#[cfg(unix)]
pub(super) fn restore_table_reads(
    ms: &mut MeasurementSet,
    yielded: &[Option<SubtableId>],
) -> MsResult<()> {
    let mut result = Ok(());
    for id in yielded {
        let table = match id {
            Some(id) => ms.subtables.get_mut(id).expect("known subtable"),
            None => &mut ms.main,
        };
        result = result.and(table.restore_automatic_read_lock().map_err(MsError::from));
    }
    result
}

/// Save MAIN with CASA's mixed storage managers
/// ([`measurement_set_main_table_bindings`]).
pub(super) fn save_main_table_with_policy(
    main: &mut Table,
    path: &Path,
    lock: Option<&TableWriteLock>,
) -> MsResult<()> {
    let options = measurement_set_table_options(path);
    let bindings = measurement_set_main_table_bindings(main);
    main.prepare_write()
        .using_write_lock(lock)
        .save_with_bindings(options, &bindings)?;
    Ok(())
}

pub(super) fn save_main_table_with_policy_and_column_overrides(
    main: &mut Table,
    path: &Path,
    column_overrides: &ColumnOverrides,
    lock: Option<&TableWriteLock>,
) -> MsResult<()> {
    let options = measurement_set_table_options(path);
    let bindings = measurement_set_main_table_bindings(main);
    main.prepare_write()
        .using_write_lock(lock)
        .save_with_column_overrides(options, &bindings, column_overrides)?;
    Ok(())
}

/// Build MAIN storage-manager bindings for the columns present in the supplied table.
pub fn measurement_set_main_table_bindings(main: &Table) -> HashMap<String, ColumnBinding> {
    let column_names: HashSet<_> = main
        .schema()
        .map(|schema| {
            schema
                .columns()
                .iter()
                .map(|column| column.name())
                .collect()
        })
        .unwrap_or_default();
    let mut bindings = HashMap::new();
    let mut bind = |name: &str, data_manager: DataManagerKind, tile_shape: Option<Vec<usize>>| {
        if column_names.contains(name) {
            bindings.insert(
                name.to_string(),
                ColumnBinding {
                    data_manager,
                    tile_shape,
                },
            );
        }
    };

    let (num_corr, num_chan) = main_visibility_cell_shape(main).unwrap_or((4, 128));
    let visibility_tile = casa_visibility_tile_shape(num_corr, num_chan, "");
    let visibility_tile_shape = Some(visibility_tile.clone());
    let flag_tile_shape = Some(visibility_tile.clone());
    let flag_category_tile_shape = Some(vec![
        visibility_tile[0],
        visibility_tile[1],
        1,
        visibility_tile[2],
    ]);
    let weight_tile_shape = Some(casa_weight_tile_shape(&visibility_tile));
    let uvw_tile_shape = Some(casa_uvw_tile_shape(&visibility_tile));

    for name in [
        "ARRAY_ID",
        "EXPOSURE",
        "FEED1",
        "FEED2",
        "FIELD_ID",
        "INTERVAL",
        "OBSERVATION_ID",
        "PROCESSOR_ID",
        "SCAN_NUMBER",
        "STATE_ID",
        "TIME",
        "TIME_CENTROID",
    ] {
        bind(name, DataManagerKind::IncrementalStMan, None);
    }
    for name in ["ANTENNA1", "ANTENNA2", "DATA_DESC_ID", "FLAG_ROW"] {
        bind(name, DataManagerKind::StandardStMan, None);
    }
    for name in [
        "DATA",
        "MODEL_DATA",
        "CORRECTED_DATA",
        "FLOAT_DATA",
        "LAG_DATA",
    ] {
        bind(
            name,
            DataManagerKind::TiledShapeStMan,
            visibility_tile_shape.clone(),
        );
    }
    bind("FLAG", DataManagerKind::TiledShapeStMan, flag_tile_shape);
    bind(
        "FLAG_CATEGORY",
        DataManagerKind::TiledShapeStMan,
        flag_category_tile_shape,
    );
    for name in ["SIGMA", "WEIGHT"] {
        bind(
            name,
            DataManagerKind::TiledShapeStMan,
            weight_tile_shape.clone(),
        );
    }
    for name in [
        "SIGMA_SPECTRUM",
        "WEIGHT_SPECTRUM",
        "CORRECTED_WEIGHT_SPECTRUM",
    ] {
        bind(
            name,
            DataManagerKind::TiledShapeStMan,
            visibility_tile_shape.clone(),
        );
    }
    bind("UVW", DataManagerKind::TiledColumnStMan, uvw_tile_shape);

    bindings
}

pub(super) fn main_visibility_cell_shape(main: &Table) -> Option<(usize, usize)> {
    if main.row_count() == 0 {
        return None;
    }
    for column in [
        "DATA",
        "MODEL_DATA",
        "CORRECTED_DATA",
        "FLOAT_DATA",
        "LAG_DATA",
    ] {
        let Ok(column) = main.column_accessor(column) else {
            continue;
        };
        let Ok(cells) = column.array_cells_owned_uncached(&[0]) else {
            continue;
        };
        let Some(Some(array)) = cells.first() else {
            continue;
        };
        let shape = array.shape();
        if shape.len() >= 2 && shape[0] > 0 && shape[1] > 0 {
            return Some((shape[0], shape[1]));
        }
    }
    None
}

/// Choose the CASA visibility tile extents in correlation, channel and row order.
pub fn casa_visibility_tile_shape(
    num_corr: usize,
    num_chan: usize,
    telescope_name: &str,
) -> Vec<usize> {
    let corr_tile = num_corr.max(1);
    let mut chan_tile = num_chan.max(1);
    let n_ifr = casa_interferometer_count(telescope_name);
    let io_block_size = 131_072usize;
    let mut element_io_block_size = io_block_size;
    if chan_tile < 100 {
        chan_tile = (io_block_size / corr_tile / n_ifr).max(1);
    } else if chan_tile < 10_000 {
        chan_tile = ((chan_tile as f32 / 99.9).sqrt().floor() as usize).max(1) * 10;
    } else {
        chan_tile = 100;
    }
    while (io_block_size / corr_tile / chan_tile) > 10 * n_ifr && chan_tile < num_chan {
        chan_tile += 2;
    }
    if (io_block_size / corr_tile / chan_tile) > 10 * n_ifr {
        element_io_block_size = 10 * n_ifr * corr_tile * chan_tile;
    }
    chan_tile = chan_tile.min(num_chan).max(1);
    let row_tile = (element_io_block_size / corr_tile / chan_tile).max(1);
    vec![corr_tile, chan_tile, row_tile]
}

/// Return CASA’s telescope-specific baseline count used to size visibility tiles.
pub fn casa_interferometer_count(telescope_name: &str) -> usize {
    match telescope_name {
        "ATCA" => 15usize,
        "VLA" => 351usize,
        "WSRT" => 91usize,
        "BIMA" => 36usize,
        "DRAO" => 21usize,
        "SMA" => 28usize,
        _ => 200usize,
    }
}

/// Project a visibility tile into the correlation-by-row shape of a WEIGHT tile.
pub fn casa_weight_tile_shape(visibility_tile_shape: &[usize]) -> Vec<usize> {
    let corr = visibility_tile_shape.first().copied().unwrap_or(1).max(1);
    let chan = visibility_tile_shape.get(1).copied().unwrap_or(1).max(1);
    let row = visibility_tile_shape.get(2).copied().unwrap_or(1).max(1);
    vec![corr, chan.saturating_mul(row).max(1)]
}

/// Choose the three-coordinate UVW tile with the row capacity of the visibility tile.
pub fn casa_uvw_tile_shape(visibility_tile_shape: &[usize]) -> Vec<usize> {
    let corr = visibility_tile_shape.first().copied().unwrap_or(1).max(1) as u128;
    let chan = visibility_tile_shape.get(1).copied().unwrap_or(1).max(1) as u128;
    let row = visibility_tile_shape.get(2).copied().unwrap_or(1).max(1) as u128;
    let rows = usize::try_from((corr * chan * row) / 3)
        .unwrap_or(usize::MAX)
        .max(1);
    vec![3, rows]
}

pub(crate) fn measurement_set_main_data_manager_sequence(
    main: &Table,
    target_column: &str,
) -> Option<u32> {
    let schema = main.schema()?;
    let bindings = measurement_set_main_table_bindings(main);
    let mut binding_seq_map: HashMap<String, u32> = HashMap::new();
    let mut next_seq = 1u32;

    for column in schema.columns() {
        let column_name = column.name();
        if main.is_virtual_column(column_name) {
            continue;
        }
        let Some(binding) = bindings.get(column_name) else {
            if column_name == target_column {
                return Some(0);
            }
            continue;
        };
        let group_key = if matches!(
            binding.data_manager,
            DataManagerKind::TiledColumnStMan
                | DataManagerKind::TiledShapeStMan
                | DataManagerKind::TiledCellStMan
                | DataManagerKind::TiledDataStMan
        ) {
            format!("{:?}:{column_name}", binding.data_manager)
        } else {
            format!("{:?}", binding.data_manager)
        };
        let seq = if let Some(seq) = binding_seq_map.get(&group_key) {
            *seq
        } else {
            let seq = next_seq;
            binding_seq_map.insert(group_key, seq);
            next_seq += 1;
            seq
        };
        if column_name == target_column {
            return Some(seq);
        }
    }

    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::builder::MeasurementSetBuilder;
    use crate::schema::main_table::OptionalMainColumn;
    use casa_core::PrimitiveType;
    use casa_tables::{ColumnSchema, TableSchema};

    #[test]
    fn tile_shape_helpers_handle_short_zero_and_overflowing_inputs() {
        assert_eq!(casa_weight_tile_shape(&[]), vec![1, 1]);
        assert_eq!(casa_weight_tile_shape(&[4, 0, 10]), vec![4, 10]);
        assert_eq!(
            casa_weight_tile_shape(&[4, usize::MAX, 2]),
            vec![4, usize::MAX]
        );
        assert_eq!(casa_uvw_tile_shape(&[]), vec![3, 1]);
        assert_eq!(casa_uvw_tile_shape(&[4, 0, 10]), vec![3, 13]);
        assert_eq!(
            casa_uvw_tile_shape(&[usize::MAX, 4, 2]),
            vec![3, usize::MAX]
        );
    }

    #[test]
    fn main_visibility_cell_shape_detects_float_data() {
        let mut ms = MeasurementSet::create_memory(
            MeasurementSetBuilder::new().with_main_column(OptionalMainColumn::FloatData),
        )
        .unwrap();
        let schema = ms.main_table().schema().unwrap().clone();
        let fields = schema
            .columns()
            .iter()
            .map(|col| {
                let value = if col.name() == "FLOAT_DATA" {
                    Value::Array(ArrayValue::Float32(ndarray::ArrayD::zeros(vec![2, 64])))
                } else {
                    crate::test_helpers::default_value(col.name())
                };
                RecordField::new(col.name(), value)
            })
            .collect();
        ms.main_table_mut()
            .add_row(RecordValue::new(fields))
            .unwrap();

        assert_eq!(main_visibility_cell_shape(ms.main_table()), Some((2, 64)));
    }

    #[test]
    fn data_manager_sequence_skips_virtual_columns() {
        let dir = tempfile::tempdir().unwrap();
        let table_path = dir.path().join("virtual_main");
        let schema = TableSchema::new(vec![
            ColumnSchema::array_variable("MODEL_DATA", PrimitiveType::Complex32, Some(2)),
            ColumnSchema::array_variable("DATA", PrimitiveType::Complex32, Some(2)),
            ColumnSchema::array_variable("FLAG", PrimitiveType::Bool, Some(2)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table.bind_taql_column("MODEL_DATA", "DATA").unwrap();

        assert_eq!(
            measurement_set_main_data_manager_sequence(&table, "MODEL_DATA"),
            None
        );
        assert_eq!(
            measurement_set_main_data_manager_sequence(&table, "DATA"),
            Some(1)
        );
        assert_eq!(
            measurement_set_main_data_manager_sequence(&table, "FLAG"),
            Some(2)
        );

        save_main_table_with_policy(&mut table, &table_path, None).unwrap();
        let reopened = Table::open(TableOptions::new(&table_path)).unwrap();
        for column in ["DATA", "FLAG"] {
            let dm = reopened
                .data_manager_info()
                .iter()
                .find(|info| info.columns.iter().any(|name| name == column))
                .expect("persisted column data manager");
            assert_eq!(
                measurement_set_main_data_manager_sequence(&table, column),
                Some(dm.seq_nr),
                "sequence mismatch for {column}"
            );
        }
    }

    #[test]
    fn open_concatenation_metadata_rejects_pathless_main() {
        let main = Table::new();
        let err = MeasurementSet::open_concatenation_metadata(main, Vec::new(), false)
            .err()
            .expect("pathless MAIN must fail");
        assert!(matches!(err, MsError::InvalidInput(_)));
    }

    #[test]
    fn save_rejects_aliased_subtable_directories_instead_of_livelocking() {
        let dir = tempfile::tempdir().unwrap();
        let ms_path = dir.path().join("aliased.ms");
        MeasurementSet::create(&ms_path, MeasurementSetBuilder::new()).unwrap();
        let mut ms = MeasurementSet::open(&ms_path).unwrap();
        ms.subtable_paths
            .insert(SubtableId::Field, ms_path.join("ANTENNA"));

        let err = ms.save().unwrap_err();
        assert!(
            matches!(err, MsError::InvalidInput(ref msg) if msg.contains("same directory")),
            "expected duplicate directory error, got {err}"
        );
    }

    #[test]
    fn failed_save_as_restores_state_and_cleans_staging_directory() {
        let dir = tempfile::tempdir().unwrap();
        let src_path = dir.path().join("src.ms");
        let dst_path = dir.path().join("dst.ms");
        let mut ms = MeasurementSet::create(&src_path, MeasurementSetBuilder::new()).unwrap();
        let original_antenna = ms.subtable_paths.get(&SubtableId::Antenna).cloned();

        let err = ms
            .save_as_using(&dst_path, |_, _, _| {
                Err(MsError::InvalidInput("injected save failure".into()))
            })
            .unwrap_err();
        assert!(err.to_string().contains("injected save failure"));
        assert_eq!(ms.path(), Some(src_path.as_path()));
        assert_eq!(
            ms.subtable_paths.get(&SubtableId::Antenna).cloned(),
            original_antenna
        );
        let staging_left = std::fs::read_dir(dir.path())
            .unwrap()
            .filter_map(|e| e.ok())
            .any(|e| {
                e.file_name()
                    .to_string_lossy()
                    .contains("casa-rs-incomplete")
            });
        assert!(
            !staging_left,
            "staging directory must be removed on failure"
        );

        // A retry to the same destination must succeed cleanly.
        ms.save_as(&dst_path).unwrap();
        assert_eq!(ms.path(), Some(dst_path.as_path()));
    }
}
