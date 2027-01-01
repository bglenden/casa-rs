// SPDX-License-Identifier: LGPL-3.0-or-later

use super::*;

pub(super) fn paged_image_put_slice_view<T: ImagePixel>(
    image: &mut PagedImage<T>,
    data: ArrayViewD<'_, T>,
    start: &[usize],
) -> Result<(), LatticeError> {
    image
        .check_writable()
        .map_err(|error| LatticeError::Table(error.to_string()))?;
    let ndim = image.shape.len();
    if start.len() != ndim {
        return Err(LatticeError::NdimMismatch {
            expected: ndim,
            got: start.len(),
        });
    }
    if data.ndim() != ndim {
        return Err(LatticeError::NdimMismatch {
            expected: ndim,
            got: data.ndim(),
        });
    }
    if start
        .iter()
        .zip(data.shape())
        .zip(&image.shape)
        .any(|((&s, &n), &dim)| s.checked_add(n).is_none_or(|limit| limit > dim))
    {
        return Err(LatticeError::ShapeMismatch {
            expected: image.shape.clone(),
            got: start
                .iter()
                .zip(data.shape())
                .map(|(&s, &n)| s.saturating_add(n))
                .collect(),
        });
    }
    if data.is_empty() {
        return Ok(());
    }
    if let Some(ref tio) = image.tiled_io {
        #[cfg(unix)]
        {
            image.pending_tile_writes = true;
        }
        if view_is_fortran_contiguous(&data)
            && let Some(slice) = data.as_slice_memory_order()
            && tio
                .borrow_mut()
                .put_aligned_fortran_order_tiles::<T>(slice, start, data.shape())
                .map_err(|e| LatticeError::Table(e.to_string()))?
        {
            return Ok(());
        }
        if let Some(slice) = data.as_slice() {
            let mut tiled = tio.borrow_mut();
            if tiled
                .put_aligned_c_order_tiles::<T>(slice, start, data.shape())
                .map_err(|e| LatticeError::Table(e.to_string()))?
            {
                return Ok(());
            }
            tiled
                .put_slice_c_order::<T>(slice, start, data.shape())
                .map_err(|e| LatticeError::Table(e.to_string()))?;
            return Ok(());
        }
        let fortran_view = data.t();
        if let Some(s) = fortran_view.as_slice() {
            tio.borrow_mut()
                .put_slice_fortran::<T>(s, start, data.shape())
                .map_err(|e| LatticeError::Table(e.to_string()))?;
            return Ok(());
        }
        let contiguous = data.as_standard_layout();
        let slice = contiguous.as_slice().expect("contiguous C-order data");
        tio.borrow_mut()
            .put_slice_c_order::<T>(slice, start, data.shape())
            .map_err(|e| LatticeError::Table(e.to_string()))?;
        return Ok(());
    }
    let mut array = image
        .read_array()
        .map_err(|e| LatticeError::Table(e.to_string()))?;
    {
        let mut view = array.slice_each_axis_mut(|axis| {
            let idx = axis.axis.index();
            Slice::from(start[idx] as isize..(start[idx] + data.shape()[idx]) as isize)
        });
        view.assign(&data);
    }
    image
        .write_array(&array)
        .map_err(|e| LatticeError::Table(e.to_string()))
}

pub(super) fn view_is_fortran_contiguous<T>(data: &ArrayViewD<'_, T>) -> bool {
    let mut expected = 1isize;
    for (&dim, &stride) in data.shape().iter().zip(data.strides()) {
        if dim <= 1 {
            continue;
        }
        if stride != expected {
            return false;
        }
        let Ok(dim_isize) = isize::try_from(dim) else {
            return false;
        };
        let Some(next) = expected.checked_mul(dim_isize) else {
            return false;
        };
        expected = next;
    }
    true
}

pub(super) fn paths_refer_to_same_dir(a: &Path, b: &Path) -> bool {
    if casa_tables::lexical_absolute(a) == casa_tables::lexical_absolute(b) {
        return true;
    }
    std::fs::canonicalize(a)
        .ok()
        .zip(std::fs::canonicalize(b).ok())
        .is_some_and(|(lhs, rhs)| lhs == rhs)
}

pub(super) fn to_array_value<T: ImagePixel>(array: &ArrayD<T>) -> ArrayValue {
    if TypeId::of::<T>() == TypeId::of::<f32>() {
        let array = unsafe_cast_ref::<T, f32>(array);
        ArrayValue::Float32(array.clone())
    } else if TypeId::of::<T>() == TypeId::of::<f64>() {
        let array = unsafe_cast_ref::<T, f64>(array);
        ArrayValue::Float64(array.clone())
    } else if TypeId::of::<T>() == TypeId::of::<Complex32>() {
        let array = unsafe_cast_ref::<T, Complex32>(array);
        ArrayValue::Complex32(array.clone())
    } else {
        let array = unsafe_cast_ref::<T, Complex64>(array);
        ArrayValue::Complex64(array.clone())
    }
}

pub(super) fn from_array_value<T: ImagePixel>(value: ArrayValue) -> Result<ArrayD<T>, ImageError> {
    if value.primitive_type() != T::PRIMITIVE_TYPE {
        return Err(ImageError::InvalidMetadata(format!(
            "type mismatch: expected {:?}, found {:?}",
            T::PRIMITIVE_TYPE,
            value.primitive_type()
        )));
    }
    match value {
        ArrayValue::Float32(array) => Ok(unsafe_cast_owned::<f32, T>(array)),
        ArrayValue::Float64(array) => Ok(unsafe_cast_owned::<f64, T>(array)),
        ArrayValue::Complex32(array) => Ok(unsafe_cast_owned::<Complex32, T>(array)),
        ArrayValue::Complex64(array) => Ok(unsafe_cast_owned::<Complex64, T>(array)),
        _ => Err(ImageError::InvalidMetadata(
            "unsupported image array value".to_string(),
        )),
    }
}

pub(super) fn unsafe_cast_ref<From: 'static, To: 'static>(array: &ArrayD<From>) -> &ArrayD<To> {
    assert_eq!(TypeId::of::<From>(), TypeId::of::<To>());
    unsafe { &*(std::ptr::from_ref(array) as *const ArrayD<To>) }
}

pub(super) fn unsafe_cast_owned<From: 'static, To: 'static>(array: ArrayD<From>) -> ArrayD<To> {
    assert_eq!(TypeId::of::<From>(), TypeId::of::<To>());
    unsafe {
        let raw = std::mem::ManuallyDrop::new(array);
        std::ptr::read(std::ptr::from_ref(&*raw) as *const ArrayD<To>)
    }
}

/// Returns the pixel type of an image on disk.
pub fn image_pixel_type(path: impl AsRef<Path>) -> Result<ImagePixelType, ImageError> {
    PagedImage::<f32>::pixel_type(path)
}

/// Image metadata and pixel storage needed for a subsequent slice read.
pub struct PagedImageReadHeader {
    /// Image pixel extents in stored axis order.
    pub shape: Vec<usize>,
    /// Image pixel and world coordinate system.
    pub coordinates: CoordinateSystem,
    /// Brightness unit of the image pixels.
    pub units: String,
    /// User-supplied image metadata.
    pub misc_info: RecordValue,
    /// Structured image metadata (`imageinfo` keyword, including restoring beams).
    pub image_info: ImageInfo,
    /// Default pixel mask name, if one is attached.
    pub default_mask_name: Option<String>,
    /// Tile cache and its bookkeeping, or the row-backed read workspace.
    /// The requested output slice is counted separately by the caller.
    pub read_buffer_bytes: usize,
}

impl<T: ImagePixel> PagedImage<T> {
    /// Flushes pixel mutations so an owned expression can safely reopen this
    /// persistent source from worker-local handles.
    pub(crate) fn flush_pixels_for_reopen(&self) -> Result<(), ImageError> {
        if let Some(tiled_io) = &self.tiled_io {
            tiled_io
                .borrow_mut()
                .flush()
                .map_err(|error| ImageError::Io(error.to_string()))
        } else {
            self.flush_table()
        }
    }

    pub(super) fn map_column_primitive_type(
        table: &Table,
        tiled_io: Option<&RefCell<TiledArrayStorage>>,
    ) -> Result<PrimitiveType, ImageError> {
        if let Some(tiled_io) = tiled_io {
            return Ok(tiled_io.borrow().pixel_type());
        }
        if let Some(schema) = table.schema()
            && let Some(column) = schema.column(MAP_COLUMN)
            && let Some(data_type) = column.data_type()
        {
            return Ok(data_type);
        }

        Ok(Self::read_map_cell(table)?.primitive_type())
    }

    pub(super) fn map_column_shape(table: &Table) -> Result<Vec<usize>, ImageError> {
        let map = table.column_accessor(MAP_COLUMN)?;
        match map.array_shapes_uncached(&[0]) {
            Ok(mut shapes) => shapes.pop().flatten().ok_or_else(Self::missing_map_cell),
            Err(_) => Ok(Self::read_map_cell(table)?.shape().to_vec()),
        }
    }

    fn read_map_cell(table: &Table) -> Result<ArrayValue, ImageError> {
        table
            .column_accessor(MAP_COLUMN)?
            .array_cells_owned_uncached(&[0])?
            .pop()
            .flatten()
            .ok_or_else(Self::missing_map_cell)
    }

    fn missing_map_cell() -> ImageError {
        ImageError::InvalidMetadata("missing 'map' column in row 0".into())
    }

    pub(super) fn open_tiled_io(
        path: &Path,
        max_cache_bytes: usize,
    ) -> Result<TiledArrayStorage, ImageError> {
        let table = Table::open_metadata_only(TableOptions::new(path))?;
        Self::open_tiled_map(path, &table, max_cache_bytes)
    }

    pub(super) fn tiled_map_sequence(table: &Table) -> Option<u32> {
        // The direct reader treats the first cube as the whole image.
        // Row-oriented managers must resolve the map cell through the table.
        table
            .data_manager_info()
            .iter()
            .find(|manager| manager.dm_type == "TiledCellStMan" && manager.columns == [MAP_COLUMN])
            .map(|manager| manager.seq_nr)
    }

    pub(super) fn open_tiled_map(
        path: &Path,
        table: &Table,
        max_cache_bytes: usize,
    ) -> Result<TiledArrayStorage, ImageError> {
        let cache_bytes = if max_cache_bytes == 0 {
            DEFAULT_TILED_ARRAY_CACHE_BYTES
        } else {
            max_cache_bytes
        };
        let sequence = Self::tiled_map_sequence(table).ok_or_else(|| {
            ImageError::InvalidMetadata("no single-column tiled map storage".into())
        })?;
        Self::validate_map_type(Self::map_column_primitive_type(table, None)?)?;
        TiledArrayStorage::open_with_cache::<T>(path, sequence, cache_bytes)
            .map_err(|e| ImageError::Io(e.to_string()))
    }

    /// Read image metadata and size the backing pixel storage for a slice.
    /// Tiled images are inspected without allocating tile or index arrays.
    /// A generic row-backed image decodes the map cell for each slice.
    /// Older managers without shape-only access read the cell while
    /// obtaining its shape.
    ///
    /// # Errors
    /// The image metadata cannot be read or its cache cannot be represented.
    pub fn read_header(
        path: impl AsRef<Path>,
        max_cache_bytes: usize,
    ) -> Result<PagedImageReadHeader, ImageError> {
        use casa_tables::TiledArrayStorageLayout;

        let path = path.as_ref();
        let cache = if max_cache_bytes == 0 {
            DEFAULT_TILED_ARRAY_CACHE_BYTES
        } else {
            max_cache_bytes
        };
        let cached_bytes = |layout: &TiledArrayStorageLayout| {
            layout
                .cache_payload_bytes()
                .and_then(|payload| {
                    payload
                        .checked_add(layout.cache_metadata_bytes()?)
                        .ok_or_else(|| {
                            casa_tables::StorageError::FormatMismatch(
                                "image cache size overflow".into(),
                            )
                        })
                })
                .map_err(|error| ImageError::Io(error.to_string()))
        };
        let table = Table::open_metadata_only(TableOptions::new(path))?;
        if let Some(sequence) = Self::tiled_map_sequence(&table) {
            Self::validate_map_type(Self::map_column_primitive_type(&table, None)?)?;
            let layout =
                TiledArrayStorageLayout::read_header::<T>(path, sequence, MAP_COLUMN, cache)
                    .map_err(|error| ImageError::Io(error.to_string()))?;
            let (coordinates, units) = Self::read_table_metadata(&table)?;
            return Ok(PagedImageReadHeader {
                shape: layout.cube_shape().to_vec(),
                coordinates,
                units,
                misc_info: Self::read_misc_info(&table).cloned().unwrap_or_default(),
                image_info: Self::read_image_info(&table)?,
                default_mask_name: Self::read_default_mask_name(&table),
                read_buffer_bytes: cached_bytes(&layout)?,
            });
        }

        let table = Table::open(TableOptions::new(path))?;
        let (coordinates, units) = Self::read_table_metadata(&table)?;
        Self::validate_map_type(Self::map_column_primitive_type(&table, None)?)?;
        let shape = Self::map_column_shape(&table)?;
        let codec_workspace = table
            .column_accessor(MAP_COLUMN)?
            .array_cell_read_buffer_bytes()?;
        let read_buffer_bytes = shape
            .iter()
            .try_fold(2 * T::ELEM_SIZE, |bytes, &axis| bytes.checked_mul(axis))
            .and_then(|bytes| bytes.checked_add(codec_workspace))
            .ok_or_else(|| ImageError::InvalidMetadata("image read size overflow".into()))?;
        Ok(PagedImageReadHeader {
            shape,
            coordinates,
            units,
            misc_info: Self::read_misc_info(&table).cloned().unwrap_or_default(),
            image_info: Self::read_image_info(&table)?,
            default_mask_name: Self::read_default_mask_name(&table),
            read_buffer_bytes,
        })
    }

    pub(super) fn tile_pixels(&self) -> usize {
        self.tile_shape
            .iter()
            .copied()
            .fold(1usize, usize::saturating_mul)
    }

    pub(super) fn element_size_bytes() -> usize {
        T::PRIMITIVE_TYPE.fixed_width_bytes().unwrap_or(0)
    }

    pub(super) fn refresh_tiled_io(&self) -> Result<(), ImageError> {
        if self.path.is_none() || self.tiled_io.is_none() {
            return Ok(());
        }
        let path = self.path.as_ref().expect("persistent image path");
        let tiled_io = Self::open_tiled_io(path, self.max_cache_bytes.get())?;
        *self
            .tiled_io
            .as_ref()
            .expect("tile-aware image")
            .borrow_mut() = tiled_io;
        Ok(())
    }

    pub(super) fn set_cache_bytes_shared(&self, max_cache_bytes: usize) -> Result<(), ImageError> {
        // Cache replacement drops the previous handle. Surface any pending
        // write error before reopening it with a different budget.
        if self.tiled_io.is_some() {
            self.flush_pixels_for_reopen()?;
        }
        let previous = self.max_cache_bytes.replace(if max_cache_bytes == 0 {
            DEFAULT_TILED_ARRAY_CACHE_BYTES
        } else {
            max_cache_bytes
        });
        if let Err(error) = self.refresh_tiled_io() {
            self.max_cache_bytes.set(previous);
            return Err(error);
        }
        self.persistent_masks.borrow_mut().clear();
        Ok(())
    }

    pub(super) fn persistent_mask_relative_path(
        record: &RecordValue,
    ) -> Result<String, ImageError> {
        match record.get("mask") {
            Some(Value::TableRef(path)) => Ok(path.clone()),
            Some(Value::Scalar(ScalarValue::String(path))) => Ok(path.clone()),
            _ => Err(ImageError::InvalidMetadata(
                "mask record is missing table reference".to_string(),
            )),
        }
    }

    pub(super) fn with_persistent_mask<R, F>(
        &self,
        name: &str,
        record: &RecordValue,
        func: F,
    ) -> Result<R, ImageError>
    where
        F: FnOnce(&PagedArray<bool>) -> Result<R, ImageError>,
    {
        if !self.persistent_masks.borrow().contains_key(name) {
            let image_path = self.path.as_deref().ok_or(ImageError::NotPersistent)?;
            let relative_path = Self::persistent_mask_relative_path(record)?;
            let resolved =
                casa_tables::try_add_directory(&relative_path, image_path).ok_or_else(|| {
                    ImageError::InvalidMetadata("mask table reference is empty".into())
                })?;
            let mask = PagedArray::<bool>::open_with_cache(resolved, self.cache_bytes())?;
            self.persistent_masks
                .borrow_mut()
                .insert(name.to_string(), mask);
        }

        let persistent_masks = self.persistent_masks.borrow();
        let mask = persistent_masks
            .get(name)
            .ok_or_else(|| ImageError::MaskNotFound(name.to_string()))?;
        func(mask)
    }

    /// Creates a new persistent image on disk.
    pub fn create(
        shape: Vec<usize>,
        coords: CoordinateSystem,
        path: impl AsRef<Path>,
    ) -> Result<Self, ImageError> {
        let tile_shape = TiledShape::new(shape.clone(), T::ELEM_SIZE)?
            .tile_shape()
            .to_vec();
        Self::create_with_tile_shape(shape, tile_shape, coords, path)
    }

    /// Creates a new persistent image with direct tile-level I/O.
    ///
    /// Unlike [`create`](Self::create), this method does *not* allocate a full
    /// in-memory default array. Instead, it sets up the table structure and a
    /// zeroed tile data file on disk. Subsequent `put_slice` / `get_slice`
    /// calls operate tile-by-tile via the typed storage seam, making plane-by-plane
    /// writes O(tiles_intersected) instead of O(total_pixels).
    ///
    /// Call [`save`](Self::save) after all writes to flush metadata.
    pub fn create_with_tile_shape(
        shape: Vec<usize>,
        tile_shape: Vec<usize>,
        coords: CoordinateSystem,
        path: impl AsRef<Path>,
    ) -> Result<Self, ImageError> {
        Self::create_with_tile_shape_and_cache(shape, tile_shape, coords, path, 0)
    }

    /// Creates a new on-disk image with an explicit tile shape and cache size limit.
    ///
    /// When `max_cache_bytes > 0` and smaller than the total image data,
    /// tile I/O uses an LRU cache, forcing real disk I/O.
    pub fn create_with_tile_shape_and_cache(
        shape: Vec<usize>,
        tile_shape: Vec<usize>,
        coords: CoordinateSystem,
        path: impl AsRef<Path>,
        max_cache_bytes: usize,
    ) -> Result<Self, ImageError> {
        let path = path.as_ref().to_path_buf();
        let cache_bytes = if max_cache_bytes == 0 {
            DEFAULT_TILED_ARRAY_CACHE_BYTES
        } else {
            max_cache_bytes
        };
        let big_endian = cfg!(target_endian = "big");
        // Validate shape, tile_shape, pixel type, and cache budget before
        // touching the filesystem so invalid layouts never leak or clobber dirs.
        TiledShape::with_tile_shape(shape.clone(), tile_shape.clone())?;
        casa_tables::TiledArrayStorageLayout::new(
            &shape,
            &tile_shape,
            T::PRIMITIVE_TYPE,
            big_endian,
            0,
            MAP_COLUMN,
            cache_bytes,
        )
        .map_err(|e| ImageError::Io(e.to_string()))?;

        // Use a variable-shape column schema to avoid allocating the full cube.
        // The actual pixel data lives in the TSM tile file, not in the table cell.
        let schema = TableSchema::new(vec![ColumnSchema::array_variable(
            MAP_COLUMN,
            T::PRIMITIVE_TYPE,
            Some(shape.len()),
        )])
        .map_err(|e| ImageError::Table(e.to_string()))?;
        let mut table = Table::with_schema(schema);
        Self::initialize_keywords(&mut table, &coords);
        table.keywords_mut().upsert(
            LOGTABLE_KEYWORD,
            Value::TableRef(subtable_reference(LOGTABLE_NAME)),
        );
        table
            .keywords_mut()
            .upsert("_tiled_io", Value::Scalar(ScalarValue::Bool(true)));
        table.set_info(TableInfo {
            table_type: "Image".into(),
            sub_type: "PAGEDIMAGE".into(),
            readme: Vec::new(),
        });
        // Add a row with a tiny 1-element placeholder array; the actual pixel
        // data lives in the TSM tile file.
        let placeholder = ArrayD::from_elem(IxDyn(&vec![1; shape.len()]), T::default());
        table.add_row(RecordValue::new(vec![RecordField::new(
            MAP_COLUMN,
            Value::Array(to_array_value(&placeholder)),
        )]))?;
        table.save(
            TableOptions::new(&path)
                .with_data_manager(DataManagerKind::TiledCellStMan)
                .with_tile_shape(tile_shape.clone()),
        )?;

        let tiled_io = TiledArrayStorage::create_with_cache::<T>(
            &path,
            &shape,
            &tile_shape,
            big_endian,
            0,
            MAP_COLUMN,
            cache_bytes,
        )
        .map_err(|e| ImageError::Io(e.to_string()))?;

        Ok(Self {
            table,
            shape,
            tile_shape,
            coords,
            path: Some(path),
            units: String::new(),
            temp_masks: BTreeMap::new(),
            persistent_masks: RefCell::new(BTreeMap::new()),
            temp_history: Vec::new(),
            tiled_io: Some(RefCell::new(tiled_io)),
            max_cache_bytes: Cell::new(cache_bytes),
            #[cfg(unix)]
            cached_modify_counter: None,
            advisory_locks: false,
            #[cfg(unix)]
            pending_tile_writes: false,
            _pixel: PhantomData,
        })
    }

    /// Opens an existing on-disk image with an explicit cache size limit.
    pub fn open_with_cache(
        path: impl AsRef<Path>,
        max_cache_bytes: usize,
    ) -> Result<Self, ImageError> {
        let path = path.as_ref().to_path_buf();
        let metadata = Table::open_metadata_only(TableOptions::new(&path))?;
        Self::open_with_metadata(path, metadata, max_cache_bytes)
    }

    pub(super) fn open_with_metadata(
        path: PathBuf,
        metadata: Table,
        max_cache_bytes: usize,
    ) -> Result<Self, ImageError> {
        if Self::tiled_map_sequence(&metadata).is_some() {
            let tiled_io = Self::open_tiled_map(&path, &metadata, max_cache_bytes)?;
            return Self::from_disk(
                path,
                metadata,
                Some(RefCell::new(tiled_io)),
                max_cache_bytes,
            );
        }
        let table = Table::open(TableOptions::new(&path))?;
        Self::from_disk(path, table, None, max_cache_bytes)
    }

    pub(super) fn from_disk(
        path: PathBuf,
        table: Table,
        tiled_io: Option<RefCell<TiledArrayStorage>>,
        max_cache_bytes: usize,
    ) -> Result<Self, ImageError> {
        let (coords, units) = Self::read_table_metadata(&table)?;
        Self::validate_map_type(Self::map_column_primitive_type(&table, tiled_io.as_ref())?)?;
        let (shape, tile_shape) = if let Some(ref tio) = tiled_io {
            let tio_ref = tio.borrow();
            (tio_ref.cube_shape().to_vec(), tio_ref.tile_shape().to_vec())
        } else {
            let shape = Self::map_column_shape(&table)?;
            let ts = TiledShape::new(shape.clone(), T::ELEM_SIZE)?
                .tile_shape()
                .to_vec();
            (shape, ts)
        };
        Ok(Self {
            #[cfg(unix)]
            cached_modify_counter: table.locked_modify_counter().ok(),
            advisory_locks: false,
            #[cfg(unix)]
            pending_tile_writes: false,
            table,
            shape,
            tile_shape,
            coords,
            path: Some(path),
            units,
            temp_masks: BTreeMap::new(),
            persistent_masks: RefCell::new(BTreeMap::new()),
            temp_history: Vec::new(),
            tiled_io,
            max_cache_bytes: Cell::new(if max_cache_bytes == 0 {
                DEFAULT_TILED_ARRAY_CACHE_BYTES
            } else {
                max_cache_bytes
            }),
            _pixel: PhantomData,
        })
    }

    pub(super) fn validate_map_type(pixel_type: PrimitiveType) -> Result<(), ImageError> {
        if pixel_type != T::PRIMITIVE_TYPE {
            return Err(ImageError::InvalidMetadata(format!(
                "image pixel type mismatch: requested {:?}, found {pixel_type:?}",
                T::PRIMITIVE_TYPE,
            )));
        }
        Ok(())
    }

    pub(super) fn read_table_metadata(
        table: &Table,
    ) -> Result<(CoordinateSystem, String), ImageError> {
        let coords = match table.keywords().get("coords") {
            Some(Value::Record(rec)) => CoordinateSystem::from_record(rec)
                .map_err(|error| ImageError::InvalidMetadata(error.to_string()))?,
            _ => CoordinateSystem::new(),
        };
        let units = match table.keywords().get("units") {
            Some(Value::Scalar(ScalarValue::String(s))) => s.clone(),
            _ => String::new(),
        };
        Ok((coords, units))
    }

    pub(super) fn read_misc_info(table: &Table) -> Option<&RecordValue> {
        match table.keywords().get("miscinfo") {
            Some(Value::Record(rec)) => Some(rec),
            _ => None,
        }
    }

    /// Opens an existing image from disk as the requested typed image.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, ImageError> {
        Self::open_with_cache(path, 0)
    }
}

impl<T: ImagePixel> PagedImage<T> {
    /// Flushes the image to its current on-disk path.
    ///
    /// When tile-aware I/O is active (via [`create_with_tile_shape`](Self::create_with_tile_shape)),
    /// pixel data is already on disk — only metadata (table.dat, table.info,
    /// keywords, logtable) is written.
    pub fn save(&mut self) -> Result<(), ImageError> {
        self.check_writable()?;
        let Some(path) = self.path.clone() else {
            return Err(ImageError::NotPersistent);
        };
        if let Some(ref tio) = self.tiled_io {
            // Flush dirty tiles to disk.
            tio.borrow_mut()
                .flush()
                .map_err(|e| ImageError::Io(e.to_string()))?;
            // Save only metadata: table.dat keywords/column keywords and
            // table.info. This preserves the existing tiled storage-manager
            // layout instead of rewriting the placeholder map cell.
            self.save_metadata_only(&path)?;
            #[cfg(unix)]
            {
                self.pending_tile_writes = false;
            }
        } else {
            if !self.temp_masks.is_empty() {
                // Flush first so the image directory exists for mask sub-tables.
                self.flush_table()?;
                self.write_all_masks(&path)?;
            }
            if !self.temp_history.is_empty() {
                self.ensure_logtable()?;
                Self::append_logtable_rows(
                    &Self::logtable_path(&path),
                    "casa-images",
                    &self.temp_history,
                )?;
                self.temp_history.clear();
            }
            self.flush_table()?;
        }
        // Ensure logtable directory exists after the image directory is created.
        let logtable_path = Self::logtable_path(&path);
        if !logtable_path.exists() {
            Self::reset_logtable(&logtable_path)?;
        }
        Ok(())
    }

    /// Saves the image to a new path and makes it persistent.
    pub fn save_as(&mut self, path: impl AsRef<Path>) -> Result<(), ImageError> {
        let dest_path = path.as_ref().to_path_buf();
        if self
            .path
            .as_deref()
            .is_some_and(|existing| paths_refer_to_same_dir(existing, &dest_path))
        {
            return self.save();
        }
        let existed_before = dest_path.symlink_metadata().is_ok();
        let dest = match self.copy_to_path(&dest_path) {
            Ok(dest) => dest,
            Err(error) => {
                if !existed_before {
                    let _ = std::fs::remove_dir_all(&dest_path);
                }
                return Err(error);
            }
        };
        *self = dest;
        Ok(())
    }

    /// Returns a reference to the underlying table metadata.
    ///
    /// For tiled images opened from disk, the table may have been loaded via a
    /// metadata-only fast path. In that case schema, keywords, column
    /// keywords, and table info are available, but row/cell access behaves as
    /// if the table has zero rows because the pixel payload is read through the
    /// image's tiled I/O path instead of materializing the `"map"` cell.
    pub fn table(&self) -> &Table {
        &self.table
    }

    /// Set the subtype of the image's on-disk table.
    pub fn set_table_subtype(&mut self, subtype: impl Into<String>) {
        let mut info = self.table.info().clone();
        info.sub_type = subtype.into();
        self.table.set_info(info);
    }

    pub(super) fn initialize_keywords(table: &mut Table, coords: &CoordinateSystem) {
        table
            .keywords_mut()
            .upsert("coords", Value::Record(coords.to_record()));
        table
            .keywords_mut()
            .upsert("units", Value::Scalar(ScalarValue::String(String::new())));
    }

    pub(super) fn read_array(&self) -> Result<ArrayD<T>, ImageError> {
        from_array_value(Self::read_map_cell(&self.table)?)
    }

    pub(super) fn write_array(&mut self, array: &ArrayD<T>) -> Result<(), ImageError> {
        self.check_writable()?;
        self.table
            .cell_accessor_mut(0, MAP_COLUMN)?
            .set(Value::Array(to_array_value(array)))?;
        Ok(())
    }

    /// Save only metadata (table.dat, table.info, keywords) when tile data is
    /// already on disk.
    pub(super) fn save_metadata_only(&mut self, path: &Path) -> Result<(), ImageError> {
        if !self.temp_masks.is_empty() {
            self.write_all_masks(path)?;
        }
        if !self.temp_history.is_empty() {
            self.ensure_logtable()?;
            Self::append_logtable_rows(
                &Self::logtable_path(path),
                "casa-images",
                &self.temp_history,
            )?;
            self.temp_history.clear();
        }
        self.table.save_metadata_only(TableOptions::new(path))?;
        Ok(())
    }

    pub(super) fn flush_table(&self) -> Result<(), ImageError> {
        if let Some(path) = &self.path {
            self.table.save(self.save_options(path))?;
        }
        Ok(())
    }

    pub(super) fn save_options(&self, path: &Path) -> TableOptions {
        TableOptions::new(path)
            .with_data_manager(DataManagerKind::TiledCellStMan)
            .with_tile_shape(self.tile_shape.clone())
    }

    fn copy_to_path(&self, dest_path: &Path) -> Result<Self, ImageError> {
        let mut dest = Self::create_with_tile_shape_and_cache(
            self.shape.clone(),
            self.tile_shape.clone(),
            self.coords.clone(),
            dest_path,
            self.cache_bytes(),
        )?;
        dest.table.set_info(self.table.info().clone());
        dest.units = self.units.clone();
        for field in self.table.keywords().fields() {
            if field.name == MASKS_KEYWORD || field.name == LOGTABLE_KEYWORD {
                continue;
            }
            dest.table
                .keywords_mut()
                .upsert(field.name.clone(), field.value.clone());
        }
        dest.table.keywords_mut().upsert(
            LOGTABLE_KEYWORD,
            Value::TableRef(subtable_reference(LOGTABLE_NAME)),
        );
        dest.table
            .keywords_mut()
            .upsert("_tiled_io", Value::Scalar(ScalarValue::Bool(true)));
        if let Some(col_kw) = self.table.column_keywords(MAP_COLUMN) {
            dest.table.set_column_keywords(MAP_COLUMN, col_kw.clone());
        }

        self.copy_pixels_to(&mut dest)?;
        self.copy_masks_to(&mut dest, dest_path)?;
        self.copy_history_to(&mut dest)?;
        dest.save()?;
        Ok(dest)
    }

    fn copy_pixels_to(&self, dest: &mut Self) -> Result<(), ImageError> {
        let ones = vec![1; self.shape.len()];
        for cursor in TraversalCursorIter::new(
            self.shape.clone(),
            self.tile_shape.clone(),
            TraversalSpec::tiles(),
        ) {
            let cursor = cursor?;
            let slice =
                <Self as Lattice<T>>::get_slice(self, &cursor.position, &cursor.shape, &ones)?;
            dest.put_slice(&slice, &cursor.position)?;
        }
        Ok(())
    }

    fn copy_masks_to(&self, dest: &mut Self, dest_path: &Path) -> Result<(), ImageError> {
        let mut copied_temp = std::collections::BTreeSet::new();
        if let Some(Value::Record(masks)) = self.table.keywords().get(MASKS_KEYWORD) {
            let mut dest_masks = masks.clone();
            point_mask_references_inside(&mut dest_masks);
            for field in masks.fields() {
                let Value::Record(region) = &field.value else {
                    continue;
                };
                if Path::new(&field.name)
                    .file_name()
                    .and_then(|name| name.to_str())
                    != Some(field.name.as_str())
                {
                    return Err(ImageError::InvalidMetadata(format!(
                        "Invalid mask name {}",
                        field.name
                    )));
                }
                if let Some(mask) = self.temp_masks.get(&field.name) {
                    dest.put_mask(&field.name, mask)?;
                    copied_temp.insert(field.name.clone());
                } else {
                    let target_mask = dest_path.join(&field.name);
                    self.with_persistent_mask(&field.name, region, |src_mask| {
                        copy_paged_mask(src_mask, &target_mask, self.cache_bytes())
                    })?;
                }
            }
            dest.table
                .keywords_mut()
                .upsert(MASKS_KEYWORD, Value::Record(dest_masks));
        }
        for (name, mask) in &self.temp_masks {
            if !copied_temp.contains(name) {
                dest.put_mask(name, mask)?;
            }
        }
        Ok(())
    }

    fn copy_history_to(&self, dest: &mut Self) -> Result<(), ImageError> {
        if let Some(src_path) = &self.path
            && Self::logtable_path(src_path).exists()
        {
            let rows = crate::image::image_history_rows(src_path)?;
            dest.append_history_entries(&rows)?;
        }
        if !self.temp_history.is_empty() {
            dest.append_history_at("casa-images", &self.temp_history)?;
        }
        Ok(())
    }
}

fn copy_paged_mask(
    source: &PagedArray<bool>,
    dest_path: &Path,
    cache_bytes: usize,
) -> Result<(), ImageError> {
    let shape = source.shape().to_vec();
    let tile_shape = source.tile_shape().to_vec();
    let mut dest = PagedArray::<bool>::create_with_cache(
        TiledShape::with_tile_shape(shape.clone(), tile_shape.clone())?,
        dest_path,
        cache_bytes,
    )?;
    let ones = vec![1; shape.len()];
    for cursor in TraversalCursorIter::new(shape, tile_shape, TraversalSpec::tiles()) {
        let cursor = cursor?;
        let slice = source.get_slice(&cursor.position, &cursor.shape, &ones)?;
        dest.put_slice(&slice, &cursor.position)?;
    }
    dest.flush()?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn create_validates_layout_before_touching_filesystem() {
        let dir = tempfile::tempdir().unwrap();
        for (name, shape, tile) in [
            ("empty_rank", vec![], vec![]),
            ("zero_dim", vec![0, 4], vec![1, 2]),
            ("zero_tile", vec![4, 4], vec![2, 0]),
            ("rank_mismatch", vec![4, 4], vec![2]),
        ] {
            let path = dir.path().join(name);
            let err = PagedImage::<f32>::create_with_tile_shape_and_cache(
                shape,
                tile,
                CoordinateSystem::new(),
                &path,
                4096,
            )
            .unwrap_err();
            assert!(
                !path.exists(),
                "{name}: invalid layout leaked dir ({err:?})"
            );
        }
    }

    #[test]
    fn save_as_preserves_tiled_pixels_metadata_masks_history_and_retargts_handle() {
        let dir = tempfile::tempdir().unwrap();
        let src_path = dir.path().join("src.image");
        let dst_path = dir.path().join("dst.image");
        let shape = vec![4, 3];
        let pixels = ArrayD::from_shape_fn(IxDyn(&shape), |p| (10 * p[1] + p[0] + 1) as f32);
        let mask = ArrayD::from_shape_fn(IxDyn(&shape), |p| (p[0] + p[1]) % 2 == 0);

        let mut created = PagedImage::<f32>::create_with_tile_shape(
            shape.clone(),
            vec![2, 2],
            CoordinateSystem::new(),
            &src_path,
        )
        .unwrap();
        created.put_slice(&pixels, &[0, 0]).unwrap();
        created.set_units("Jy/beam").unwrap();
        created
            .set_misc_info(RecordValue::new(vec![RecordField::new(
                "tag",
                Value::Scalar(ScalarValue::String("orig".into())),
            )]))
            .unwrap();
        created.put_mask("mask0", &mask).unwrap();
        created.set_default_mask("mask0").unwrap();
        created.add_history("created").unwrap();
        created.save().unwrap();
        drop(created);

        // Open via metadata-only fast path (0 rows in self.table!) and save_as.
        let mut opened = PagedImage::<f32>::open(&src_path).unwrap();
        assert_eq!(opened.table().row_count(), 0);
        // Same-path save_as must preserve the source image rather than clobbering it.
        opened.save_as(&src_path).unwrap();
        assert_eq!(
            PagedImage::<f32>::open(&src_path).unwrap().get().unwrap(),
            pixels
        );

        opened.save_as(&dst_path).unwrap();
        assert_eq!(opened.name(), Some(dst_path.as_path()));
        // Subsequent edits must write to dst_path without mutating src_path.
        opened.put_at(999.0, &[0, 0]).unwrap();
        opened.save().unwrap();
        drop(opened);

        let reopened_src = PagedImage::<f32>::open(&src_path).unwrap();
        assert_eq!(reopened_src.get().unwrap(), pixels);

        let reopened_dst = PagedImage::<f32>::open(&dst_path).unwrap();
        let mut expected_dst = pixels;
        expected_dst[[0, 0]] = 999.0;
        assert_eq!(reopened_dst.get().unwrap(), expected_dst);
        assert_eq!(reopened_dst.units(), "Jy/beam");
        assert_eq!(reopened_dst.default_mask_name().as_deref(), Some("mask0"));
        assert_eq!(reopened_dst.get_mask().unwrap(), Some(mask));
        assert_eq!(reopened_dst.history().unwrap(), vec!["created".to_string()]);
        assert_eq!(
            crate::image::image_history_rows(&dst_path).unwrap().len(),
            1
        );
    }

    #[test]
    fn put_slice_view_accepts_valid_zero_sized_slice_on_tiled_image() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("empty_put.image");
        let mut image =
            PagedImage::<f32>::create(vec![4, 4], CoordinateSystem::new(), &path).unwrap();
        let empty = ArrayD::<f32>::zeros(IxDyn(&[0, 4]));
        image.put_slice_view(empty.view(), &[0, 0]).unwrap();
        image.put_slice_view(empty.view(), &[4, 0]).unwrap();
        assert!(image.put_slice_view(empty.view(), &[5, 0]).is_err());
    }

    #[test]
    fn with_persistent_mask_rejects_degenerate_reference() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("degen_mask.image");
        let mut image =
            PagedImage::<f32>::create(vec![2, 2], CoordinateSystem::new(), &path).unwrap();
        let mut masks = RecordValue::default();
        masks.upsert("bad", Value::Record(make_paged_mask_record("", &[2, 2])));
        image
            .table
            .keywords_mut()
            .upsert(MASKS_KEYWORD, Value::Record(masks));
        let err = image.get_named_mask("bad").unwrap_err();
        assert!(matches!(err, ImageError::InvalidMetadata(_)), "{err:?}");
    }
}
