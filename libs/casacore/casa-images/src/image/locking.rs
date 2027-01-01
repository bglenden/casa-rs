// SPDX-License-Identifier: LGPL-3.0-or-later

use std::cell::RefCell;
use std::path::{Path, PathBuf};

use casa_tables::{LockMode, LockOptions, LockType, Table, TableOptions, TableUseLock};

use super::{AnyPagedImage, ImageError, ImagePixel, ImagePixelType, PagedImage};

fn open_read_locked_table(path: &Path, attempts: u32) -> Result<(Table, bool), ImageError> {
    if TableUseLock::readonly_without_lock_file(path) {
        return Ok((Table::open(TableOptions::new(path))?, true));
    }
    let table = Table::open_with_lock_attempts(
        TableOptions::new(path),
        LockOptions::new(LockMode::AutoLocking),
        attempts,
    )?;
    let advisory_locks = table.lock_options().is_none();
    Ok((table, advisory_locks))
}

impl AnyPagedImage {
    /// Opens an existing image and retains a read lock on its table.
    ///
    /// Uses casacore-compatible locking and keeps the tiled payload lazy.
    /// The read lock is acquired before reading metadata. Applications can
    /// acquire a write lock before a mutation with [`PagedImage::lock`].
    pub fn open_with_lock(path: impl AsRef<Path>, attempts: u32) -> Result<Self, ImageError> {
        let path = path.as_ref().to_path_buf();
        let (table, advisory_locks) = open_read_locked_table(&path, attempts)?;
        let kind = ImagePixelType::from_primitive_type(
            PagedImage::<f32>::map_column_primitive_type(&table, None)?,
        )?;
        match kind {
            ImagePixelType::Float32 => {
                PagedImage::from_locked_disk(path, table, 0, advisory_locks).map(Self::Float32)
            }
            ImagePixelType::Float64 => {
                PagedImage::from_locked_disk(path, table, 0, advisory_locks).map(Self::Float64)
            }
            ImagePixelType::Complex32 => {
                PagedImage::from_locked_disk(path, table, 0, advisory_locks).map(Self::Complex32)
            }
            ImagePixelType::Complex64 => {
                PagedImage::from_locked_disk(path, table, 0, advisory_locks).map(Self::Complex64)
            }
        }
    }
}

impl<T: ImagePixel> PagedImage<T> {
    pub(crate) fn open_read_locked_with_cache(
        path: &Path,
        max_cache_bytes: usize,
    ) -> Result<Self, ImageError> {
        let (table, advisory_locks) = open_read_locked_table(path, 0)?;
        Self::from_locked_disk(path.to_path_buf(), table, max_cache_bytes, advisory_locks)
    }

    fn from_locked_disk(
        path: PathBuf,
        table: Table,
        max_cache_bytes: usize,
        advisory_locks: bool,
    ) -> Result<Self, ImageError> {
        let tiled_io = if Self::tiled_map_sequence(&table).is_some() {
            Some(RefCell::new(Self::open_tiled_map(
                &path,
                &table,
                max_cache_bytes,
            )?))
        } else {
            None
        };
        let mut image = Self::from_disk(path, table, tiled_io, max_cache_bytes)?;
        image.advisory_locks = advisory_locks;
        Ok(image)
    }

    /// Acquires a casacore-compatible table lock on a locking-enabled image.
    ///
    /// See [`Table::lock`] for the meaning of `nattempts`. A new table
    /// generation refreshes the coordinates and invalidates image caches.
    pub fn lock(&mut self, kind: LockType, nattempts: u32) -> Result<bool, ImageError> {
        if self.advisory_locks {
            return Ok(true);
        }
        if self.has_lock(kind) {
            self.table.resync_locked()?;
        } else if !self.table.lock(kind, nattempts)? {
            return Ok(false);
        }
        let counter = self.table.locked_modify_counter()?;
        if self.cached_modify_counter != Some(counter) {
            self.refresh_image_cache()?;
            self.cached_modify_counter = Some(counter);
        }
        Ok(true)
    }

    /// Reports whether this handle holds the given lock.
    pub fn has_lock(&self, kind: LockType) -> bool {
        self.advisory_locks || self.table.has_lock(kind)
    }

    /// Flushes a held write lock and releases this handle's table lock.
    pub fn unlock(&mut self) -> Result<(), ImageError> {
        if self.advisory_locks {
            return Ok(());
        }
        if self.has_lock(LockType::Write) {
            if self.pending_tile_writes
                || self.table.holds_unflushed_changes()
                || !self.temp_masks.is_empty()
                || !self.temp_history.is_empty()
            {
                self.save()?;
            }
            self.table.publish_writes()?;
            self.cached_modify_counter = Some(self.table.locked_modify_counter()?);
        }
        if self.tiled_io.is_some() {
            self.table.unlock_metadata_only()?;
        } else {
            self.table.unlock()?;
        }
        Ok(())
    }

    /// Yields a held automatic lock if another process requested it.
    ///
    /// Checks the casacore request list at the table's inspection interval.
    pub fn release_requested_lock(&mut self) -> Result<(), ImageError> {
        if self.table.auto_lock_release_requested()? {
            self.unlock()?;
        }
        Ok(())
    }

    fn refresh_image_cache(&mut self) -> Result<(), ImageError> {
        let (coords, units) = Self::read_table_metadata(&self.table)?;
        let (shape, tile_shape, tiled_io) = match &self.path {
            Some(path) if Self::tiled_map_sequence(&self.table).is_some() => {
                let refreshed =
                    Self::open_tiled_map(path, &self.table, self.max_cache_bytes.get())?;
                let shape = refreshed.cube_shape().to_vec();
                let tile_shape = refreshed.tile_shape().to_vec();
                (shape, tile_shape, Some(RefCell::new(refreshed)))
            }
            _ => {
                Self::validate_map_type(Self::map_column_primitive_type(&self.table, None)?)?;
                let shape = Self::map_column_shape(&self.table)?;
                let tile_shape = casa_lattices::TiledShape::new(shape.clone(), T::ELEM_SIZE)?
                    .tile_shape()
                    .to_vec();
                (shape, tile_shape, None)
            }
        };
        self.shape = shape;
        self.tile_shape = tile_shape;
        self.tiled_io = tiled_io;
        self.coords = coords;
        self.units = units;
        self.persistent_masks.get_mut().clear();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_coordinates::CoordinateSystem;
    use casa_core::{ArrayD, ArrayValue, PrimitiveType, RecordField, RecordValue, Value};
    use casa_tables::{ColumnSchema, DataManagerKind, TableSchema};
    use ndarray::IxDyn;

    #[test]
    fn open_with_lock_propagates_corrupt_tiled_storage_error() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("corrupt.image");
        let mut created =
            PagedImage::<f32>::create(vec![4, 4], CoordinateSystem::new(), &path).unwrap();
        created.save().unwrap();
        drop(created);
        // Truncate the tiled payload so TiledArrayStorage::open_with_cache fails.
        std::fs::write(path.join("table.f0_TSM0"), b"").unwrap();
        let err = AnyPagedImage::open_with_lock(&path, 1).unwrap_err();
        assert!(matches!(err, ImageError::Io(_)), "{err:?}");
    }

    #[test]
    fn refresh_image_cache_updates_non_tiled_shape_and_tile_shape() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("shape_refresh.image");
        let write_tiled_shape = |shape: &[usize], val: f32| {
            let mut table = Table::with_schema(
                TableSchema::new(vec![ColumnSchema::array_fixed(
                    "map",
                    PrimitiveType::Float32,
                    shape.to_vec(),
                )])
                .unwrap(),
            );
            table
                .add_row(RecordValue::new(vec![RecordField::new(
                    "map",
                    Value::Array(ArrayValue::Float32(ArrayD::from_elem(IxDyn(shape), val))),
                )]))
                .unwrap();
            table
                .save(
                    TableOptions::new(&path)
                        .with_data_manager(DataManagerKind::TiledShapeStMan)
                        .with_tile_shape(vec![2, 2, 1]),
                )
                .unwrap();
        };

        write_tiled_shape(&[4, 4], 1.0);
        let mut reader = PagedImage::<f32>::open_read_locked_with_cache(&path, 0).unwrap();
        assert_eq!(reader.shape(), &[4, 4]);
        reader.unlock().unwrap();

        // Rewrite with a larger shape and bump lock sync data.
        write_tiled_shape(&[6, 8], 2.5);
        assert!(reader.lock(LockType::Read, 1).unwrap());
        assert_eq!(reader.shape(), &[6, 8]);
        assert_eq!(reader.tile_shape().len(), 2);
        assert!(
            reader
                .tile_shape()
                .iter()
                .zip(reader.shape())
                .all(|(&t, &d)| t > 0 && t <= d)
        );
        assert_eq!(reader.get_at(&[5, 7]).unwrap(), 2.5);
        reader.unlock().unwrap();
    }
}
