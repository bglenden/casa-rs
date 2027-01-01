// SPDX-License-Identifier: LGPL-3.0-or-later
//! Bounded block reads for the append writer's generated column sources.
use casa_core::{ArrayValue, PrimitiveType, ScalarValue};
use casa_observation::ObservationError;
use casa_tables::{Table, TableError};
use std::sync::Mutex;

pub(super) const SCALAR_ROWS: usize = 512;
pub(super) const ARRAY_BYTES: usize = 256 * 1024;

/// Encoded files bound strings when their manager cannot report header-only
/// lengths. This is conservative for a table mixing strings with science data.
pub(super) fn text_bound(path: &std::path::Path) -> Result<usize, ObservationError> {
    std::fs::read_dir(path)
        .map_err(super::error)?
        .try_fold(0usize, |total, entry| {
            let entry = entry.map_err(super::error)?;
            if entry.file_name() == "table.lock" {
                return Ok(total);
            }
            // Follow symlinks so symlinked table data files are not under-counted.
            let metadata = std::fs::metadata(entry.path()).map_err(super::error)?;
            if metadata.is_file() {
                total
                    .checked_add(usize::try_from(metadata.len()).map_err(super::error)?)
                    .ok_or_else(|| super::error("encoded table size overflows usize"))
            } else {
                Ok(total)
            }
        })
}

fn checked_add_bytes(a: usize, b: usize) -> Result<usize, ObservationError> {
    a.checked_add(b)
        .ok_or_else(|| super::error("append copy memory overflows usize"))
}

fn checked_mul_bytes(a: usize, b: usize) -> Result<usize, ObservationError> {
    a.checked_mul(b)
        .ok_or_else(|| super::error("append copy memory overflows usize"))
}

/// The source descriptors, bounded source blocks and SSM save buffers coexist.
/// Tiled reads can stage two tiles; scalar save's bound also covers its index
/// and encoding buffers. Source bucket indices use at most two usize pairs per
/// row; they are metadata, rather than copies of the old science arrays.
pub(super) fn admit_copy<R>(
    template: &Table,
    left: &Table,
    right: &Table,
    text_bound: usize,
    reserve: &impl Fn(&'static str, usize) -> Result<R, ObservationError>,
) -> Result<R, ObservationError> {
    let error = |e: TableError| ObservationError::Storage(Box::new(e));
    let metadata = |bytes: Option<usize>| {
        bytes.ok_or_else(|| {
            ObservationError::Storage("append source has unmodeled retained table state".into())
        })
    };
    let template_bytes = metadata(template.retained_owned_metadata_bytes())?;
    let mut bytes = checked_add_bytes(
        template_bytes,
        metadata(left.retained_read_metadata_bytes())?,
    )?;
    bytes = checked_add_bytes(bytes, metadata(right.retained_read_metadata_bytes())?)?;
    let columns = template
        .schema()
        .ok_or_else(|| super::error("table has no schema"))?
        .columns();
    let text_factor = columns
        .iter()
        .filter(|column| column.data_type() == Some(PrimitiveType::String))
        .map(|column| {
            if matches!(column.column_type(), casa_tables::ColumnType::Array(_)) {
                16
            } else {
                4
            }
        })
        .max()
        .unwrap_or(0);
    let text_bytes = text_bound
        .checked_mul(text_factor)
        .ok_or_else(|| super::error("append text memory overflows usize"))?;
    bytes = checked_add_bytes(bytes, text_bytes)?;
    let streamed_scalar_bytes = casa_tables::streamed_scalar_columns_resident_bytes(columns.len())
        .ok_or_else(|| ObservationError::Storage("append copy memory overflows usize".into()))?;
    bytes = checked_add_bytes(bytes, streamed_scalar_bytes)?;
    let bucket_index_bytes = checked_mul_bytes(
        checked_mul_bytes(left.row_count().max(right.row_count()), 4)?,
        size_of::<usize>(),
    )?;
    bytes = checked_add_bytes(bytes, bucket_index_bytes)?;
    for column in columns {
        let column_bytes = match column.column_type() {
            casa_tables::ColumnType::Array(_) => {
                let tiles = left
                    .array_column_tile_bytes(column.name())
                    .map_err(error)?
                    .unwrap_or(0)
                    .max(
                        right
                            .array_column_tile_bytes(column.name())
                            .map_err(error)?
                            .unwrap_or(0),
                    );
                let tile_bytes = checked_mul_bytes(2, tiles)?;
                let array_block = checked_add_bytes(
                    checked_mul_bytes(2, ARRAY_BYTES)?,
                    checked_mul_bytes(128, size_of::<Option<ArrayValue>>())?,
                )?;
                checked_add_bytes(tile_bytes, array_block)?
            }
            _ => checked_mul_bytes(
                checked_mul_bytes(2, SCALAR_ROWS)?,
                size_of::<Option<ScalarValue>>(),
            )?,
        };
        bytes = checked_add_bytes(bytes, column_bytes)?;
    }
    // Save clones table descriptors while binding generated columns.
    bytes = checked_add_bytes(bytes, checked_mul_bytes(2, template_bytes)?)?;
    reserve("copying existing simulated observations", bytes)
}

pub(super) struct Block<T, R = ()> {
    owner: usize,
    first: usize,
    values: Vec<Option<T>>,
    extra: Option<R>,
}

impl<T, R> Default for Block<T, R> {
    fn default() -> Self {
        Self {
            owner: 0,
            first: 0,
            values: Vec::new(),
            extra: None,
        }
    }
}

impl<T: Clone, R> Block<T, R> {
    fn contains(&self, table: &Table, row: usize) -> bool {
        self.owner == std::ptr::from_ref(table) as usize
            && row >= self.first
            && row - self.first < self.values.len()
    }
    fn store(&mut self, table: &Table, first: usize, values: Vec<Option<T>>) {
        self.owner = std::ptr::from_ref(table) as usize;
        self.first = first;
        self.values = values;
    }
    fn value(&self, row: usize) -> Option<Option<T>> {
        row.checked_sub(self.first)
            .and_then(|idx| self.values.get(idx))
            .cloned()
    }
}

pub(super) fn scalar(
    table: &Table,
    key: &str,
    row: usize,
    cache: &Mutex<Block<ScalarValue>>,
) -> Result<Option<ScalarValue>, TableError> {
    let mut cache = cache.lock().expect("append scalar block");
    if !cache.contains(table, row) {
        if row >= table.row_count() {
            return Ok(None);
        }
        let end = table.row_count().min(row.saturating_add(SCALAR_ROWS));
        let indices: Vec<_> = (row..end).collect();
        cache.store(
            table,
            row,
            table
                .column_accessor(key)?
                .scalar_cells_owned_for_rows(&indices)?,
        );
    }
    cache.value(row).ok_or_else(|| {
        TableError::Storage(format!(
            "scalar block read for column {key} row {row} returned fewer cells than requested"
        ))
    })
}

pub(super) fn array<R>(
    table: &Table,
    key: &str,
    row: usize,
    cache: &Mutex<Block<ArrayValue, R>>,
    reserve: &impl Fn(&'static str, usize) -> Result<R, ObservationError>,
) -> Result<Option<ArrayValue>, ObservationError> {
    let mut cache = cache.lock().expect("append array block");
    if !cache.contains(table, row) {
        if row >= table.row_count() {
            return Ok(None);
        }
        let column = table.column_accessor(key).map_err(super::error)?;
        let end = table.row_count().min(row.saturating_add(64));
        let candidates: Vec<_> = (row..end).collect();
        let text = table
            .schema()
            .and_then(|schema| schema.column(key))
            .and_then(|column| column.data_type())
            == Some(PrimitiveType::String);
        let mut extra = None;
        let count = if text {
            1
        } else {
            let size = column
                .array_shapes_uncached(&candidates)
                .map_err(super::error)?
                .iter()
                .flatten()
                .map(|shape| shape.iter().copied().fold(16usize, usize::saturating_mul))
                .max()
                .unwrap_or(1)
                .max(1);
            // A single cell can exceed the target block size. Admit its
            // decoded cache, returned clone and encoding before reading it.
            let bytes = size
                .checked_mul(3)
                .ok_or_else(|| super::error("append cell size overflows usize"))?
                .saturating_sub(2 * ARRAY_BYTES);
            if bytes != 0 {
                extra = Some(reserve("copying an oversized simulated cell", bytes)?);
            }
            (ARRAY_BYTES / size).clamp(1, candidates.len())
        };
        cache.store(
            table,
            row,
            column
                .array_cells_owned_uncached(&candidates[..count])
                .map_err(super::error)?,
        );
        // Keep the previous grant through the new read and replacement.
        cache.extra = extra;
    }
    cache.value(row).ok_or_else(|| {
        super::error(format!(
            "array block read for column {key} row {row} returned fewer cells than requested"
        ))
    })
}

#[cfg(test)]
mod tests {
    use std::cell::Cell;
    use std::fs;
    use std::io;
    use std::os::unix::fs::symlink;

    use casa_core::{RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, DataManagerKind, TableOptions, TableSchema};
    use ndarray::{ArrayD, IxDyn};

    use super::*;

    struct Charge<'a>(&'a Cell<usize>);

    impl Drop for Charge<'_> {
        fn drop(&mut self) {
            self.0.set(0);
        }
    }

    #[test]
    fn oversized_block_holds_its_grant_when_the_next_block_is_refused() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("source");
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            "EXTRA",
            PrimitiveType::Float64,
            Some(1),
        )])
        .unwrap();
        let mut source = Table::with_schema(schema);
        for value in [1.0, 2.0] {
            source
                .add_row(RecordValue::new(vec![RecordField::new(
                    "EXTRA",
                    Value::Array(ArrayValue::Float64(ArrayD::from_elem(
                        IxDyn(&[16_384]),
                        value,
                    ))),
                )]))
                .unwrap();
        }
        source
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let source = Table::open(TableOptions::new(&path)).unwrap();
        let held = Cell::new(0);
        let reserve = |phase, bytes| {
            assert_eq!(phase, "copying an oversized simulated cell");
            assert_eq!(bytes, ARRAY_BYTES);
            if held.get() != 0 {
                return Err(ObservationError::Storage(Box::new(io::Error::new(
                    io::ErrorKind::OutOfMemory,
                    "one oversized block fits",
                ))));
            }
            held.set(bytes);
            Ok(Charge(&held))
        };
        let cache = Mutex::new(Block::default());
        assert!(
            array(&source, "EXTRA", 0, &cache, &reserve)
                .unwrap()
                .is_some()
        );
        assert_eq!(held.get(), ARRAY_BYTES);
        let refusal = array(&source, "EXTRA", 1, &cache, &reserve).unwrap_err();
        let ObservationError::Storage(error) = refusal else {
            panic!("expected the caller's memory refusal");
        };
        assert_eq!(
            error.downcast_ref::<io::Error>().unwrap().kind(),
            io::ErrorKind::OutOfMemory,
        );
        assert_eq!(held.get(), ARRAY_BYTES);
        assert!(
            array(&source, "EXTRA", 0, &cache, &reserve)
                .unwrap()
                .is_some()
        );
        drop(cache);
        assert_eq!(held.get(), 0);
    }

    #[test]
    fn text_bound_follows_file_symlinks_and_skips_lock_file() {
        let root = tempfile::tempdir().unwrap();
        let dir = root.path().join("table");
        let external = root.path().join("external.bin");
        fs::create_dir(&dir).unwrap();
        fs::write(&external, vec![0u8; 1024]).unwrap();
        fs::write(dir.join("table.dat"), vec![0u8; 256]).unwrap();
        fs::write(dir.join("table.lock"), vec![0u8; 512]).unwrap();
        symlink(&external, dir.join("table.f0")).unwrap();

        assert_eq!(text_bound(&dir).unwrap(), 1024 + 256);
    }

    #[test]
    fn scalar_and_array_out_of_range_rows_do_not_panic() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("small");
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("KEY", PrimitiveType::Int32),
            ColumnSchema::array_variable("DATA", PrimitiveType::Float32, Some(1)),
        ])
        .unwrap();
        let mut table = Table::with_schema(schema);
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("KEY", Value::Scalar(ScalarValue::Int32(1))),
                RecordField::new(
                    "DATA",
                    Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(&[2]), 1.0))),
                ),
            ]))
            .unwrap();
        table
            .save(TableOptions::new(&path).with_data_manager(DataManagerKind::StandardStMan))
            .unwrap();
        let opened = Table::open(TableOptions::new(&path)).unwrap();
        let scalar_cache = Mutex::new(Block::default());
        let array_cache = Mutex::new(Block::default());
        let reserve = |_: &'static str, _: usize| -> Result<(), ObservationError> { Ok(()) };

        assert_eq!(scalar(&opened, "KEY", 1, &scalar_cache).unwrap(), None);
        assert_eq!(
            scalar(&opened, "KEY", usize::MAX, &scalar_cache).unwrap(),
            None
        );
        assert_eq!(
            array(&opened, "DATA", 1, &array_cache, &reserve).unwrap(),
            None
        );
        assert_eq!(
            array(&opened, "DATA", usize::MAX, &array_cache, &reserve).unwrap(),
            None
        );
    }
}
