// SPDX-License-Identifier: LGPL-3.0-or-later
//! Disk-backed lattice using tiled table storage.

use std::any::Any;
use std::cell::{Cell, RefCell};
use std::path::Path;

use casa_core::{Complex32, Complex64, PrimitiveType, RecordField, RecordValue, Value};
use casa_tables::{
    ColumnSchema, DEFAULT_TILED_ARRAY_CACHE_BYTES, Table, TableOptions, TableSchema, TilePixel,
    TiledArrayStorage, TiledArrayStorageLayout, TiledFileIoStats,
};
use ndarray::{ArrayD, IxDyn};

use crate::element::LatticeElement;
use crate::error::LatticeError;
use crate::lattice::{Lattice, LatticeMut};
use crate::tiled_shape::TiledShape;
use crate::traversal::{TraversalCacheHint, TraversalCacheScope, recommended_tile_cache_size};
use crate::value_bridge;

/// Column name used by `PagedArray` — matches C++ casacore convention.
const COLUMN_NAME: &str = "PagedArray";

/// A disk-backed N-dimensional lattice using tiled table storage.
///
/// Corresponds to the C++ `PagedArray<T>` class. Data is stored in a
/// one-row casacore table with a single array column named `"PagedArray"`,
/// using `TiledCellStMan` for tiled I/O.
///
/// # On-disk format
///
/// The table has:
/// - One column named `"PagedArray"` with fixed array shape
/// - One row containing the entire lattice as a single array cell
/// - `TiledCellStMan` storage manager with the specified tile shape
///
/// This format is fully compatible with C++ casacore's `PagedArray`.
///
/// # Examples
///
/// ```rust,no_run
/// use casa_lattices::{PagedArray, TiledShape, Lattice, LatticeMut};
///
/// // Create a new 64x64 PagedArray on disk:
/// let ts = TiledShape::new(vec![64, 64], std::mem::size_of::<f64>()).unwrap();
/// let mut pa = PagedArray::<f64>::create(ts, "/tmp/test_paged.table").unwrap();
/// pa.set(1.0).unwrap();
///
/// // Reopen:
/// let pa2 = PagedArray::<f64>::open("/tmp/test_paged.table").unwrap();
/// assert_eq!(pa2.shape(), &[64, 64]);
/// ```
pub struct PagedArray<T: LatticeElement> {
    /// Interior mutability for the table handle, enabling auto-reopen
    /// from `&self` read methods after `temp_close()`.
    table: RefCell<Option<Table>>,
    /// Direct tile-level access to the underlying `TiledCellStMan` payload.
    ///
    /// This mirrors C++ `PagedArray`'s direct slice access through the tiled
    /// array accessor instead of materializing the entire lattice for each
    /// unit-stride slice operation.
    tiled_io: RefCell<Option<TiledArrayStorage>>,
    shape: Vec<usize>,
    tile_shape: Vec<usize>,
    max_cache_bytes: Cell<usize>,
    explicitly_temp_closed: Cell<bool>,
    path: Option<Box<Path>>,
    _phantom: std::marker::PhantomData<T>,
}

struct PagedArrayTraversalCacheScope<'a, T: LatticeElement> {
    array: &'a PagedArray<T>,
    previous_cache_bytes: usize,
}

impl<T: LatticeElement> TraversalCacheScope for PagedArrayTraversalCacheScope<'_, T> {}

impl<T: LatticeElement> Drop for PagedArrayTraversalCacheScope<'_, T> {
    fn drop(&mut self) {
        let _ = self.array.set_cache_bytes_shared(self.previous_cache_bytes);
    }
}

/// Helper to map TableError to LatticeError.
fn table_err(e: casa_tables::TableError) -> LatticeError {
    LatticeError::Table(e.to_string())
}

fn tiled_io_err(e: casa_tables::StorageError) -> LatticeError {
    match e {
        casa_tables::StorageError::Interrupted => LatticeError::Interrupted,
        other => LatticeError::Table(other.to_string()),
    }
}

macro_rules! dispatch_tiled_pixel {
    ($prim:expr, $ty:ident => $body:expr) => {
        dispatch_tiled_pixel!(@arms $prim, $ty => $body;
            Bool => bool, UInt8 => u8, Int16 => i16, UInt16 => u16, Int32 => i32, UInt32 => u32,
            Int64 => i64, Float32 => f32, Float64 => f64, Complex32 => Complex32, Complex64 => Complex64,
        )
    };
    (@arms $prim:expr, $ty:ident => $body:expr; $($variant:ident => $concrete:ty),+ $(,)?) => {
        match $prim {
            $(PrimitiveType::$variant => { type $ty = $concrete; $body })+
            PrimitiveType::String => Err(LatticeError::Table(
                "tiled I/O is not supported for this PagedArray element type".to_string(),
            )),
        }
    };
}

impl<T: LatticeElement> PagedArray<T> {
    fn get_slice_impl(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
        after_bool_tile: Option<&mut dyn FnMut() -> bool>,
    ) -> Result<ArrayD<T>, LatticeError> {
        crate::array_lattice::validate_slice(start, shape, stride, &self.shape)?;
        if shape.contains(&0) {
            return Ok(ArrayD::from_elem(IxDyn(shape), T::default()));
        }

        let is_unit_stride = stride.iter().all(|&s| s == 1);
        if self.path.is_some() {
            self.auto_reopen_tiled_io()?;
            if let Some(ref mut tio) = *self.tiled_io.borrow_mut() {
                if is_unit_stride {
                    return Self::tiled_get_slice(tio, start, shape, after_bool_tile);
                }
                if after_bool_tile.is_none() {
                    return dispatch_tiled_pixel!(T::PRIMITIVE_TYPE, Ty => Self::cast_tiled(
                        tio.get_strided_slice::<Ty>(start, shape, stride).map_err(tiled_io_err)?
                    ));
                }
                let bounding_shape: Vec<usize> = shape
                    .iter()
                    .zip(stride.iter())
                    .map(|(&count, &step)| (count - 1) * step + 1)
                    .collect();
                let bounding = Self::tiled_get_slice(tio, start, &bounding_shape, after_bool_tile)?;
                let slice_info: Vec<ndarray::SliceInfoElem> = bounding_shape
                    .iter()
                    .zip(stride.iter())
                    .map(|(&extent, &step)| ndarray::SliceInfoElem::Slice {
                        start: 0,
                        end: Some(extent as isize),
                        step: step.min(extent.max(1)) as isize,
                    })
                    .collect();
                return Ok(bounding.slice(slice_info.as_slice()).to_owned());
            }
        }

        self.with_array(|arr| {
            let slice_info: Vec<ndarray::SliceInfoElem> = start
                .iter()
                .zip(shape.iter())
                .zip(stride.iter())
                .enumerate()
                .map(|(axis, ((&s, &n), &st))| {
                    let end = s + (n - 1) * st + 1;
                    ndarray::SliceInfoElem::Slice {
                        start: s as isize,
                        end: Some(end as isize),
                        step: st.min(self.shape[axis].max(1)) as isize,
                    }
                })
                .collect();

            arr.slice(slice_info.as_slice()).to_owned()
        })
    }

    fn supports_tiled_io() -> bool {
        T::PRIMITIVE_TYPE != PrimitiveType::String
    }

    fn open_tiled_io(
        path: &Path,
        max_cache_bytes: usize,
    ) -> Result<TiledArrayStorage, LatticeError> {
        TiledArrayStorage::open_for_pixel_type(path, 0, T::PRIMITIVE_TYPE, max_cache_bytes)
            .map_err(tiled_io_err)
    }

    fn element_size_bytes() -> usize {
        T::PRIMITIVE_TYPE.fixed_width_bytes().unwrap_or(0)
    }

    fn tile_pixels(&self) -> usize {
        self.tile_shape.iter().product()
    }

    fn refresh_tiled_io(&self) -> Result<(), LatticeError> {
        if self.path.is_none() || !Self::supports_tiled_io() {
            return Ok(());
        }
        if self.explicitly_temp_closed.get() && self.tiled_io.borrow().is_none() {
            return Ok(());
        }

        if let Some(ref mut tio) = *self.tiled_io.borrow_mut() {
            tio.flush().map_err(tiled_io_err)?;
        }
        let path = self.path.as_ref().expect("persistent path");
        let tiled_io = Self::open_tiled_io(path, self.max_cache_bytes.get())?;
        *self.tiled_io.borrow_mut() = Some(tiled_io);
        Ok(())
    }

    fn set_cache_bytes_shared(&self, max_cache_bytes: usize) -> Result<(), LatticeError> {
        let previous = self.max_cache_bytes.replace(max_cache_bytes);
        if let Err(error) = self.refresh_tiled_io() {
            self.max_cache_bytes.set(previous);
            return Err(error);
        }
        Ok(())
    }

    fn apply_traversal_cache_hint(
        &self,
        hint: &TraversalCacheHint,
    ) -> Result<Option<usize>, LatticeError> {
        if self.path.is_none() || !Self::supports_tiled_io() {
            return Ok(None);
        }
        let previous_cache_bytes = self.max_cache_bytes.get();
        let elem_size = Self::element_size_bytes().max(1);
        let recommended_tiles =
            recommended_tile_cache_size(&self.shape, &self.tile_shape, hint, None).max(1);
        let recommended_bytes = recommended_tiles
            .saturating_mul(self.tile_pixels())
            .saturating_mul(elem_size);
        if previous_cache_bytes == recommended_bytes {
            return Ok(None);
        }
        self.set_cache_bytes_shared(recommended_bytes)?;
        Ok(Some(previous_cache_bytes))
    }

    pub(crate) fn with_cache_hint_guard<S, R>(
        target: &mut S,
        mut get_pa: impl FnMut(&mut S) -> Option<&mut Self>,
        hint: &TraversalCacheHint,
        f: impl FnOnce(&mut S) -> Result<R, LatticeError>,
    ) -> Result<R, LatticeError> {
        let previous = match get_pa(target) {
            Some(pa) => pa.apply_traversal_cache_hint(hint)?,
            None => None,
        };
        let Some(previous_cache_bytes) = previous else {
            return f(target);
        };
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| f(target))) {
            Ok(result) => {
                let restore = get_pa(target)
                    .map(|pa| pa.set_cache_bytes_shared(previous_cache_bytes))
                    .unwrap_or(Ok(()));
                match (result, restore) {
                    (Err(err), _) => Err(err),
                    (Ok(_), Err(err)) => Err(err),
                    (Ok(value), Ok(())) => Ok(value),
                }
            }
            Err(payload) => {
                if let Some(pa) = get_pa(target) {
                    let _ = pa.set_cache_bytes_shared(previous_cache_bytes);
                }
                std::panic::resume_unwind(payload);
            }
        }
    }

    fn cast_tiled<From: 'static, To: 'static>(value: From) -> Result<To, LatticeError> {
        let mut slot = Some(value);
        (&mut slot as &mut dyn Any)
            .downcast_mut::<Option<To>>()
            .and_then(Option::take)
            .ok_or_else(|| LatticeError::Table("internal PagedArray tiled type mismatch".into()))
    }

    fn tiled_get_slice(
        tio: &mut TiledArrayStorage,
        start: &[usize],
        shape: &[usize],
        after_tile: Option<&mut dyn FnMut() -> bool>,
    ) -> Result<ArrayD<T>, LatticeError> {
        if T::PRIMITIVE_TYPE == PrimitiveType::Bool {
            let arr = match after_tile {
                Some(cb) => tio.get_slice_with_tile_check::<bool>(start, shape, cb),
                None => tio.get_slice::<bool>(start, shape),
            }
            .map_err(tiled_io_err)?;
            return Self::cast_tiled(arr);
        }
        dispatch_tiled_pixel!(T::PRIMITIVE_TYPE, Ty => Self::cast_tiled(
            tio.get_slice::<Ty>(start, shape).map_err(tiled_io_err)?
        ))
    }

    fn tiled_put_at_typed<U: 'static + Clone + TilePixel>(
        tio: &mut TiledArrayStorage,
        value: T,
        position: &[usize],
    ) -> Result<(), LatticeError> {
        let typed: U = Self::cast_tiled(value)?;
        let stack_ones = [1usize; 8];
        let heap_ones;
        let ones: &[usize] = if position.len() <= stack_ones.len() {
            &stack_ones[..position.len()]
        } else {
            heap_ones = vec![1; position.len()];
            &heap_ones
        };
        tio.put_slice_fortran::<U>(&[typed], position, ones)
            .map_err(tiled_io_err)
    }

    fn tiled_get_all(tio: &mut TiledArrayStorage) -> Result<ArrayD<T>, LatticeError> {
        macro_rules! get_all_arms {
            ($($variant:ident => $ty:ty),+ $(,)?) => {
                match T::PRIMITIVE_TYPE {
                    $(PrimitiveType::$variant => {
                        Self::cast_tiled(tio.get_all::<$ty>().map_err(tiled_io_err)?)
                    })+
                    _ => Err(LatticeError::Table(
                        "tiled I/O is not supported for this PagedArray element type".to_string(),
                    )),
                }
            };
        }
        get_all_arms!(
            Bool => bool, UInt8 => u8, Int16 => i16, UInt16 => u16, Int32 => i32, UInt32 => u32,
            Int64 => i64, Float32 => f32, Float64 => f64, Complex32 => Complex32, Complex64 => Complex64,
        )
    }

    fn tiled_put_slice_typed<U: 'static + Clone + TilePixel>(
        tio: &mut TiledArrayStorage,
        data: &ArrayD<T>,
        start: &[usize],
    ) -> Result<(), LatticeError> {
        let typed = (data as &dyn Any)
            .downcast_ref::<ArrayD<U>>()
            .ok_or_else(|| {
                LatticeError::Table("internal PagedArray tiled type mismatch".to_string())
            })?;
        let mut view = typed.view();
        while view.ndim() < start.len() {
            let axis = view.ndim();
            view = view.insert_axis(ndarray::Axis(axis));
        }
        if let Some(slice) = view.to_slice() {
            tio.put_slice_c_order::<U>(slice, start, view.shape())
                .map_err(tiled_io_err)?;
            return Ok(());
        }
        if let Some(slice) = view.view().reversed_axes().to_slice() {
            tio.put_slice_fortran::<U>(slice, start, view.shape())
                .map_err(tiled_io_err)?;
            return Ok(());
        }
        let contiguous = view.as_standard_layout();
        tio.put_slice_c_order::<U>(
            contiguous.as_slice().expect("contiguous C-order data"),
            start,
            view.shape(),
        )
        .map_err(tiled_io_err)
    }

    /// Creates a new `PagedArray` at the given path with the specified shape.
    ///
    /// The table is created immediately on disk. The array is initialized
    /// with zero/default values.
    pub fn create(tiled_shape: TiledShape, path: impl AsRef<Path>) -> Result<Self, LatticeError> {
        Self::create_with_cache(tiled_shape, path, DEFAULT_TILED_ARRAY_CACHE_BYTES)
    }

    /// Creates a persistent array with an explicit tile-cache budget in bytes.
    ///
    /// The logical array is allocated on disk, not in memory. Construction
    /// retains only tile-sized table metadata and the cache selected by this
    /// budget; it never installs the default cache first. The budget must be
    /// positive. Tiled storage retains at least one tile, even when that tile
    /// exceeds the requested budget, so resource planners must admit both the
    /// tile size and the cache budget. Slice result buffers are additional to
    /// the cache and are owned by the caller.
    pub fn create_with_cache(
        tiled_shape: TiledShape,
        path: impl AsRef<Path>,
        cache_budget_bytes: usize,
    ) -> Result<Self, LatticeError> {
        let layout = Self::storage_layout(tiled_shape, cache_budget_bytes)?;
        Self::create_planned(&layout, path)
    }

    /// Prepare exact standard-table metadata and physical backing capacities.
    ///
    /// This performs no filesystem I/O and allocates no pixel payload. Retain
    /// and account for the returned layout while creating an admitted array.
    pub fn storage_layout(
        tiled_shape: TiledShape,
        cache_budget_bytes: usize,
    ) -> Result<TiledArrayStorageLayout, LatticeError> {
        TiledArrayStorageLayout::new(
            tiled_shape.shape(),
            tiled_shape.tile_shape(),
            T::PRIMITIVE_TYPE,
            cfg!(target_endian = "big"),
            0,
            COLUMN_NAME,
            cache_budget_bytes,
        )
        .map_err(tiled_io_err)
    }

    /// Create a persistent array directly from its prepared metadata and layout.
    ///
    /// No placeholder cell or generic Table row/cache is allocated or retained.
    /// The layout remains borrowed across cache/index construction.
    pub fn create_planned(
        layout: &TiledArrayStorageLayout,
        path: impl AsRef<Path>,
    ) -> Result<Self, LatticeError> {
        if layout.pixel_type() != T::PRIMITIVE_TYPE {
            return Err(LatticeError::Table(
                "PagedArray layout pixel type mismatch".into(),
            ));
        }
        let path = path.as_ref();
        let tiled_io =
            TiledArrayStorage::create_planned_table(path, layout).map_err(tiled_io_err)?;
        Ok(Self {
            table: RefCell::new(None),
            tiled_io: RefCell::new(Some(tiled_io)),
            shape: layout.cube_shape().to_vec(),
            tile_shape: layout.tile_shape().to_vec(),
            max_cache_bytes: Cell::new(layout.cache_budget_bytes()),
            explicitly_temp_closed: Cell::new(false),
            path: Some(path.into()),
            _phantom: std::marker::PhantomData,
        })
    }

    /// Maximum persistent heap for the prepared cache, indexes, dimensions and paths.
    ///
    /// This excludes the inline `PagedArray<T>` owner, the separately retained
    /// prepared layout, and caller-owned ndarray windows. Its cache component
    /// includes the lazily allocated flat cache at its largest state.
    pub fn planned_persistent_heap_bytes(
        layout: &TiledArrayStorageLayout,
        path: &Path,
    ) -> Result<usize, LatticeError> {
        if layout.pixel_type() != T::PRIMITIVE_TYPE {
            return Err(LatticeError::Table(
                "PagedArray layout pixel type mismatch".into(),
            ));
        }
        let storage = layout.retained_heap_bytes(path).map_err(tiled_io_err)?;
        layout
            .cube_shape()
            .len()
            .checked_mul(2 * size_of::<usize>())
            .and_then(|bytes| bytes.checked_add(path.as_os_str().len()))
            .and_then(|bytes| bytes.checked_add(storage))
            .ok_or_else(|| LatticeError::Table("PagedArray metadata size overflow".into()))
    }

    /// Exact currently owned persistent heap, including cache/index/path metadata.
    ///
    /// Returns an error for scratch arrays, whose generic Table owner is not a
    /// typed storage capability. Inline object sizes and caller slice buffers
    /// are deliberately separate from this heap projection.
    pub fn owned_persistent_heap_bytes(&self) -> Result<usize, LatticeError> {
        let Some(path) = &self.path else {
            return Err(LatticeError::Table(
                "scratch array has no typed persistent ledger".into(),
            ));
        };
        let dimensions = self
            .shape
            .capacity()
            .checked_add(self.tile_shape.capacity())
            .and_then(|count| count.checked_mul(size_of::<usize>()))
            .ok_or_else(|| LatticeError::Table("PagedArray metadata size overflow".into()))?;
        let storage = self
            .tiled_io
            .borrow()
            .as_ref()
            .map(TiledArrayStorage::owned_heap_bytes)
            .transpose()
            .map_err(tiled_io_err)?
            .unwrap_or(0);
        dimensions
            .checked_add(path.as_os_str().len())
            .and_then(|bytes| bytes.checked_add(storage))
            .ok_or_else(|| LatticeError::Table("PagedArray metadata size overflow".into()))
    }

    /// Typed storage I/O counters, or zero while the array is temporarily closed.
    pub fn io_stats(&self) -> TiledFileIoStats {
        self.tiled_io
            .borrow()
            .as_ref()
            .map(TiledArrayStorage::io_stats)
            .unwrap_or_default()
    }

    /// File descriptors retained by this typed array at the observation point.
    pub fn owned_file_handles(&self) -> usize {
        self.tiled_io
            .borrow()
            .as_ref()
            .map(TiledArrayStorage::owned_file_handles)
            .unwrap_or(0)
    }
    /// Creates a scratch (temporary) `PagedArray` that is not persisted.
    ///
    /// The data lives in a memory-backed table. Equivalent to C++
    /// `PagedArray(shape)` with no path argument.
    pub fn new_scratch(tiled_shape: TiledShape) -> Result<Self, LatticeError> {
        let shape = tiled_shape.shape().to_vec();
        let tile_shape = tiled_shape.tile_shape().to_vec();

        let schema = TableSchema::new(vec![ColumnSchema::array_fixed(
            COLUMN_NAME,
            T::PRIMITIVE_TYPE,
            shape.clone(),
        )])
        .map_err(|e| LatticeError::Table(e.to_string()))?;

        let mut table = Table::with_schema_memory(schema);

        let data = ArrayD::from_elem(IxDyn(&shape), T::default());
        let array_value = value_bridge::into_array_value(data);
        let row = RecordValue::new(vec![RecordField::new(
            COLUMN_NAME,
            Value::Array(array_value),
        )]);
        table.add_row(row).map_err(table_err)?;

        Ok(Self {
            table: RefCell::new(Some(table)),
            tiled_io: RefCell::new(None),
            shape,
            tile_shape,
            max_cache_bytes: Cell::new(0),
            explicitly_temp_closed: Cell::new(false),
            path: None,
            _phantom: std::marker::PhantomData,
        })
    }

    /// Opens an existing `PagedArray` from disk.
    ///
    /// The table must have been created by a `PagedArray` (Rust or C++),
    /// with a single column named `"PagedArray"`.
    pub fn open(path: impl AsRef<Path>) -> Result<Self, LatticeError> {
        Self::open_with_cache(path, DEFAULT_TILED_ARRAY_CACHE_BYTES)
    }

    /// Opens an existing `PagedArray` from disk with an explicit cache size.
    ///
    /// The cache budget must be positive, as required by typed tiled storage.
    /// Use [`Self::open`] for the repository's fixed 64 MiB default.
    pub fn open_with_cache(
        path: impl AsRef<Path>,
        max_cache_bytes: usize,
    ) -> Result<Self, LatticeError> {
        let path = path.as_ref();
        if !Self::supports_tiled_io() {
            return Err(LatticeError::Table(format!(
                "PagedArray does not support tiled storage for {:?}",
                T::PRIMITIVE_TYPE
            )));
        }
        // Validate the standard table control file and single "PagedArray" column schema
        // without retaining its generic row owner.
        let table = Table::open_metadata_only(TableOptions::new(path)).map_err(table_err)?;
        if !table
            .schema()
            .is_some_and(|s| s.columns().len() == 1 && s.column(COLUMN_NAME).is_some())
        {
            return Err(LatticeError::Table(format!(
                "table at {} is not a PagedArray (expected single column '{COLUMN_NAME}')",
                path.display()
            )));
        }
        drop(table);
        let tiled_io = Some(Self::open_tiled_io(path, max_cache_bytes)?);
        let tio = tiled_io.as_ref().expect("supported tiled PagedArray");
        let shape = tio.cube_shape().to_vec();
        let tile_shape = tio.tile_shape().to_vec();

        Ok(Self {
            table: RefCell::new(None),
            tiled_io: RefCell::new(tiled_io),
            shape,
            tile_shape,
            max_cache_bytes: Cell::new(max_cache_bytes),
            explicitly_temp_closed: Cell::new(false),
            path: Some(path.into()),
            _phantom: std::marker::PhantomData,
        })
    }

    /// Returns the tile shape used by this `PagedArray`.
    pub fn tile_shape(&self) -> &[usize] {
        &self.tile_shape
    }

    /// Returns the filesystem path, if any.
    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Returns the configured maximum tile-cache size in pixels.
    ///
    /// Persistent arrays always report their effective bounded cache.
    pub fn maximum_cache_size_pixels(&self) -> usize {
        let elem_size = Self::element_size_bytes();
        let max_cache_bytes = self.max_cache_bytes.get();
        if elem_size == 0 || max_cache_bytes == 0 {
            0
        } else {
            max_cache_bytes / elem_size
        }
    }

    /// Sets the maximum tile-cache size in pixels.
    ///
    /// Persistent arrays require a positive budget. An invalid budget or an
    /// I/O failure leaves the previous cache setting in effect.
    ///
    /// Mirrors C++ `PagedArray::setMaximumCacheSize`.
    pub fn set_maximum_cache_size_pixels(
        &mut self,
        how_many_pixels: usize,
    ) -> Result<(), LatticeError> {
        let elem_size = Self::element_size_bytes();
        let max_cache_bytes = if elem_size == 0 {
            0
        } else {
            how_many_pixels.saturating_mul(elem_size)
        };
        if self.path.is_some() && max_cache_bytes == 0 {
            return Err(LatticeError::Table(
                "persistent array cache budget must be positive".into(),
            ));
        }
        self.set_cache_bytes_shared(max_cache_bytes)
    }

    /// Sets the cache size to hold approximately `how_many_tiles` tiles.
    ///
    /// Persistent arrays require at least one tile.
    ///
    /// Mirrors C++ `PagedArray::setCacheSizeInTiles`.
    pub fn set_cache_size_in_tiles(&mut self, how_many_tiles: usize) -> Result<(), LatticeError> {
        if how_many_tiles == 0 {
            return self.set_maximum_cache_size_pixels(0);
        }
        let pixels = self.tile_pixels().saturating_mul(how_many_tiles);
        self.set_maximum_cache_size_pixels(pixels)
    }

    /// Returns `true` if the array has been temp-closed.
    pub fn is_temp_closed(&self) -> bool {
        self.explicitly_temp_closed.get()
    }

    /// Releases the in-memory table, flushing to disk first if persistent.
    ///
    /// For scratch (no-path) arrays this is a no-op. After `temp_close()`,
    /// subsequent reads/writes will auto-reopen from disk.
    pub fn temp_close(&mut self) -> Result<(), LatticeError> {
        if self.path.is_none() {
            return Ok(());
        }
        self.flush()?;
        *self.table.get_mut() = None;
        *self.tiled_io.get_mut() = None;
        self.explicitly_temp_closed.set(true);
        Ok(())
    }

    /// Explicitly reopens a temp-closed array from disk.
    ///
    /// No-op if the table is already open or if this is a scratch array.
    pub fn reopen(&mut self) -> Result<(), LatticeError> {
        if self.tiled_io.get_mut().is_some() || self.path.is_none() {
            self.explicitly_temp_closed.set(false);
            return Ok(());
        }
        self.auto_reopen()
    }

    /// Ensures the table is open, reopening from disk if needed.
    ///
    /// Uses interior mutability so that `&self` read methods can
    /// transparently reopen after `temp_close()`.
    fn auto_reopen(&self) -> Result<(), LatticeError> {
        if self.path.is_some() {
            self.auto_reopen_tiled_io()?;
            self.explicitly_temp_closed.set(false);
            return Ok(());
        }
        if self.table.borrow().is_none() {
            return Err(LatticeError::Table(
                "cannot reopen scratch PagedArray after temp_close".to_string(),
            ));
        }
        Ok(())
    }

    fn auto_reopen_tiled_io(&self) -> Result<(), LatticeError> {
        if self.path.is_none() || !Self::supports_tiled_io() {
            return Ok(());
        }
        if self.tiled_io.borrow().is_none() {
            let path = self.path.as_ref().expect("persistent path");
            let tiled_io = Self::open_tiled_io(path, self.max_cache_bytes.get())?;
            *self.tiled_io.borrow_mut() = Some(tiled_io);
        }
        Ok(())
    }

    /// Flushes changes to disk (for persistent arrays).
    ///
    /// If the array is already temporarily closed with no open tiled handle,
    /// all writes were flushed during `temp_close()` and this is a no-op.
    pub fn flush(&self) -> Result<(), LatticeError> {
        if self.path.is_some()
            && let Some(ref mut tio) = *self.tiled_io.borrow_mut()
        {
            tio.flush().map_err(tiled_io_err)?;
        }
        Ok(())
    }

    /// Keep the table borrow local so callers can copy just the requested pixels.
    fn with_array<R>(&self, read: impl FnOnce(&ArrayD<T>) -> R) -> Result<R, LatticeError> {
        self.auto_reopen()?;
        let table_ref = self.table.borrow();
        let table = table_ref.as_ref().unwrap();
        let cell = table
            .cell_accessor(0, COLUMN_NAME)
            .map_err(table_err)?
            .value()
            .map_err(table_err)?
            .ok_or_else(|| LatticeError::Table("PagedArray cell not found".to_string()))?;
        match cell {
            Value::Array(av) => value_bridge::array_ref(av).map(read),
            _ => Err(LatticeError::Table("unexpected scalar cell".to_string())),
        }
    }

    /// Writes the full array to the table cell without cloning it.
    fn write_full_array(&mut self, data: ArrayD<T>) -> Result<(), LatticeError> {
        self.auto_reopen()?;
        let array_value = value_bridge::into_array_value(data);
        self.table
            .get_mut()
            .as_mut()
            .unwrap()
            .cell_accessor_mut(0, COLUMN_NAME)
            .map_err(table_err)?
            .set(Value::Array(array_value))
            .map_err(table_err)
    }
}

impl PagedArray<bool> {
    /// Read a mask slice using the usual storage cache and tile order.
    /// A true callback after a completed physical tile interrupts the slice.
    /// In-memory representations without physical tiles complete as one read.
    pub fn get_mask_slice_with_tile_check(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
        mut after_tile: impl FnMut() -> bool,
    ) -> Result<ArrayD<bool>, LatticeError> {
        self.get_slice_impl(start, shape, stride, Some(&mut after_tile))
    }
}

impl<T: LatticeElement + TilePixel> PagedArray<T> {
    /// Transfer a unit-stride window into caller-owned Fortran-order storage.
    /// This deliberately requires the tiled persistent representation: it never
    /// materializes the complete array as a fallback.
    pub fn read_slice_into(
        &self,
        start: &[usize],
        shape: &[usize],
        destination: &mut [T],
    ) -> Result<(), LatticeError> {
        self.auto_reopen_tiled_io()?;
        let mut storage = self.tiled_io.borrow_mut();
        storage
            .as_mut()
            .ok_or_else(|| LatticeError::Table("typed tiled storage is unavailable".into()))?
            .get_slice_into(start, shape, destination)
            .map_err(tiled_io_err)
    }

    /// Write a Fortran-order window from a borrowed slice without an ndarray
    /// conversion or a second window-sized allocation.
    pub fn write_slice_from(
        &mut self,
        start: &[usize],
        shape: &[usize],
        values: &[T],
    ) -> Result<(), LatticeError> {
        if start.len() != self.shape.len()
            || shape.len() != self.shape.len()
            || shape.contains(&0)
            || start
                .iter()
                .zip(shape)
                .zip(&self.shape)
                .any(|((&offset, &len), &extent)| {
                    offset.checked_add(len).is_none_or(|end| end > extent)
                })
            || shape.iter().try_fold(1usize, |n, &dim| n.checked_mul(dim)) != Some(values.len())
        {
            return Err(LatticeError::ShapeMismatch {
                expected: self.shape.clone(),
                got: shape.to_vec(),
            });
        }
        self.auto_reopen()?;
        self.tiled_io
            .get_mut()
            .as_mut()
            .ok_or_else(|| LatticeError::Table("typed tiled storage is unavailable".into()))?
            .put_slice_fortran(values, start, shape)
            .map_err(tiled_io_err)
    }
}

impl<T: LatticeElement> Lattice<T> for PagedArray<T> {
    fn shape(&self) -> &[usize] {
        &self.shape
    }

    fn is_persistent(&self) -> bool {
        self.path.is_some()
    }

    fn is_paged(&self) -> bool {
        true
    }

    fn get_at(&self, position: &[usize]) -> Result<T, LatticeError> {
        crate::array_lattice::validate_position(position, &self.shape)?;
        if self.path.is_some() {
            self.auto_reopen_tiled_io()?;
            if let Some(ref mut tio) = *self.tiled_io.borrow_mut() {
                return dispatch_tiled_pixel!(T::PRIMITIVE_TYPE, Ty => Self::cast_tiled(
                    tio.get_at::<Ty>(position).map_err(tiled_io_err)?
                ));
            }
        }
        self.with_array(|arr| arr[IxDyn(position)].clone())
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        self.get_slice_impl(start, shape, stride, None)
    }

    fn get(&self) -> Result<ArrayD<T>, LatticeError> {
        if self.path.is_some() {
            self.auto_reopen_tiled_io()?;
            if let Some(ref mut tio) = *self.tiled_io.borrow_mut() {
                return Self::tiled_get_all(tio);
            }
        }
        self.with_array(Clone::clone)
    }

    fn advised_max_pixels(&self) -> usize {
        self.tile_shape.iter().product()
    }

    fn nice_cursor_shape(&self) -> Vec<usize> {
        self.tile_shape.clone()
    }

    fn enter_traversal_cache_scope<'a>(
        &'a self,
        hint: &TraversalCacheHint,
    ) -> Result<Option<Box<dyn TraversalCacheScope + 'a>>, LatticeError> {
        Ok(self
            .apply_traversal_cache_hint(hint)?
            .map(|previous_cache_bytes| {
                Box::new(PagedArrayTraversalCacheScope {
                    array: self,
                    previous_cache_bytes,
                }) as Box<dyn TraversalCacheScope + 'a>
            }))
    }
}

impl<T: LatticeElement> LatticeMut<T> for PagedArray<T> {
    fn with_traversal_cache_hint_mut<R>(
        &mut self,
        hint: &TraversalCacheHint,
        f: impl FnOnce(&mut Self) -> Result<R, LatticeError>,
    ) -> Result<R, LatticeError> {
        Self::with_cache_hint_guard(self, |this| Some(this), hint, f)
    }

    fn put_at(&mut self, value: T, position: &[usize]) -> Result<(), LatticeError> {
        crate::array_lattice::validate_position(position, &self.shape)?;
        if self.path.is_some() {
            self.auto_reopen()?;
            if let Some(ref mut tio) = *self.tiled_io.borrow_mut() {
                return dispatch_tiled_pixel!(
                    T::PRIMITIVE_TYPE,
                    Ty => Self::tiled_put_at_typed::<Ty>(tio, value, position)
                );
            }
        }
        let mut current = self.with_array(Clone::clone)?;
        current[IxDyn(position)] = value;
        self.write_full_array(current)
    }

    fn put_slice(&mut self, data: &ArrayD<T>, start: &[usize]) -> Result<(), LatticeError> {
        let ndim = self.shape.len();
        if start.len() != ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: start.len(),
            });
        }
        if data.ndim() > ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: data.ndim(),
            });
        }
        for axis in 0..ndim {
            let extent = data.shape().get(axis).copied().unwrap_or(1);
            if start[axis]
                .checked_add(extent)
                .is_none_or(|end| end > self.shape[axis])
            {
                return Err(LatticeError::ShapeMismatch {
                    expected: self.shape.clone(),
                    got: (0..ndim)
                        .map(|a| {
                            let n = data.shape().get(a).copied().unwrap_or(1);
                            start[a].saturating_add(n)
                        })
                        .collect(),
                });
            }
        }
        if data.is_empty() {
            return Ok(());
        }

        if self.path.is_some() {
            self.auto_reopen()?;
            if let Some(ref mut tio) = *self.tiled_io.borrow_mut() {
                dispatch_tiled_pixel!(
                    T::PRIMITIVE_TYPE,
                    Ty => Self::tiled_put_slice_typed::<Ty>(tio, data, start)
                )?;
                return Ok(());
            }
        }

        let mut current = self.with_array(Clone::clone)?;
        let mut target = current.view_mut();
        for (axis, &origin) in start.iter().enumerate().rev() {
            let extent = data.shape().get(axis).copied().unwrap_or(1);
            if axis >= data.ndim() {
                target = target.index_axis_move(ndarray::Axis(axis), origin);
            } else if extent != self.shape[axis] {
                target.slice_axis_inplace(ndarray::Axis(axis), (origin..origin + extent).into());
            }
        }
        target.assign(data);

        self.write_full_array(current)
    }

    fn set(&mut self, value: T) -> Result<(), LatticeError> {
        if self.path.is_some() && Self::supports_tiled_io() {
            let full_tile = ArrayD::from_elem(IxDyn(&self.tile_shape), value.clone());
            let cursors = crate::TraversalCursorIter::new(
                self.shape.clone(),
                self.tile_shape.clone(),
                crate::TraversalSpec::tiles(),
            );
            for cursor in cursors {
                let cursor = cursor?;
                if cursor.shape == self.tile_shape {
                    self.put_slice(&full_tile, &cursor.position)?;
                } else {
                    let edge = ArrayD::from_elem(IxDyn(&cursor.shape), value.clone());
                    self.put_slice(&edge, &cursor.position)?;
                }
            }
            Ok(())
        } else {
            let data = ArrayD::from_elem(IxDyn(&self.shape), value);
            let start = vec![0; self.shape.len()];
            self.put_slice(&data, &start)
        }
    }
}

impl<T: LatticeElement> std::fmt::Debug for PagedArray<T> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PagedArray")
            .field("shape", &self.shape)
            .field("tile_shape", &self.tile_shape)
            .field("max_cache_bytes", &self.max_cache_bytes.get())
            .field("path", &self.path)
            .field("element_type", &T::PRIMITIVE_TYPE)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{LatticeIterExt, TraversalSpec};

    #[test]
    fn scratch_create_and_access() {
        let ts = TiledShape::new(vec![4, 4], 8).unwrap();
        let mut pa = PagedArray::<f64>::new_scratch(ts).unwrap();

        assert_eq!(pa.shape(), &[4, 4]);
        assert!(!pa.is_persistent());
        assert!(pa.is_paged());

        // All values should be zero initially.
        assert_eq!(pa.get_at(&[0, 0]).unwrap(), 0.0);

        // Put and get.
        pa.put_at(3.125, &[1, 2]).unwrap();
        assert_eq!(pa.get_at(&[1, 2]).unwrap(), 3.125);
    }

    #[test]
    fn scratch_set_all() {
        let ts = TiledShape::new(vec![3, 3], 4).unwrap();
        let mut pa = PagedArray::<i32>::new_scratch(ts).unwrap();
        pa.set(42).unwrap();
        let data = pa.get().unwrap();
        assert!(data.iter().all(|&v| v == 42));
    }

    #[test]
    fn scratch_get_slice() {
        let ts = TiledShape::new(vec![4, 4], 8).unwrap();
        let mut pa = PagedArray::<f64>::new_scratch(ts).unwrap();

        let data = ArrayD::from_shape_fn(IxDyn(&[4, 4]), |idx| (idx[0] * 4 + idx[1]) as f64);
        pa.put_slice(&data, &[0, 0]).unwrap();

        let slice = pa.get_slice(&[1, 1], &[2, 2], &[1, 1]).unwrap();
        assert_eq!(slice.shape(), &[2, 2]);
        assert_eq!(slice[IxDyn(&[0, 0])], 5.0);
        assert_eq!(slice[IxDyn(&[1, 1])], 10.0);

        // Both axes select pixels 1 and 3, reaching the last pixel.
        assert_eq!(
            pa.get_slice(&[1, 1], &[2, 2], &[2, 2]).unwrap(),
            ndarray::array![[5.0, 7.0], [13.0, 15.0]].into_dyn()
        );
    }

    #[test]
    fn scratch_reads_own_selected_strings_after_a_write() {
        let shape = TiledShape::new(vec![5], size_of::<String>()).unwrap();
        let mut array = PagedArray::<String>::new_scratch(shape).unwrap();
        let names = ndarray::array!["A", "B", "C", "D", "E"].mapv(str::to_owned);
        array.put_slice(&names.into_dyn(), &[0]).unwrap();

        let last = array.get_at(&[4]).unwrap();
        let selected = array.get_slice(&[0], &[3], &[2]).unwrap();
        array.put_at("new".to_owned(), &[4]).unwrap();
        assert_eq!(array.get_at(&[4]).unwrap(), "new");
        drop(array);

        assert_eq!(last, "E");
        assert_eq!(selected.as_slice().unwrap(), ["A", "C", "E"]);
    }

    #[test]
    fn create_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("test_paged.table");

        {
            let ts = TiledShape::new(vec![8, 8], 8).unwrap();
            let mut pa = PagedArray::<f64>::create(ts, &path).unwrap();
            pa.set(2.5).unwrap();
            pa.flush().unwrap();
        }

        {
            let pa = PagedArray::<f64>::open(&path).unwrap();
            assert_eq!(pa.shape(), &[8, 8]);
            assert!(pa.is_persistent());
            let data = pa.get().unwrap();
            assert!(data.iter().all(|&v| v == 2.5));
        }
    }

    #[test]
    fn reopen_preserves_explicit_tile_shape() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("explicit_tiles.table");
        let ts = TiledShape::with_tile_shape(vec![16, 16, 16], vec![8, 4, 2]).unwrap();

        let pa = PagedArray::<f32>::create(ts, &path).unwrap();
        assert_eq!(pa.tile_shape(), &[8, 4, 2]);
        pa.flush().unwrap();

        let reopened = PagedArray::<f32>::open(&path).unwrap();
        assert_eq!(reopened.tile_shape(), &[8, 4, 2]);
        assert_eq!(reopened.nice_cursor_shape(), vec![8, 4, 2]);
    }

    #[test]
    fn multiple_types() {
        let mut pa_f32 =
            PagedArray::<f32>::new_scratch(TiledShape::new(vec![4], 4).unwrap()).unwrap();
        pa_f32.set(1.5f32).unwrap();
        assert_eq!(pa_f32.get_at(&[0]).unwrap(), 1.5f32);

        let mut pa_i64 =
            PagedArray::<i64>::new_scratch(TiledShape::new(vec![4], 8).unwrap()).unwrap();
        pa_i64.set(100i64).unwrap();
        assert_eq!(pa_i64.get_at(&[0]).unwrap(), 100i64);
    }

    #[test]
    fn temp_close_and_reopen_persistent() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("close_reopen.table");
        let ts = TiledShape::new(vec![4, 4], 8).unwrap();
        let mut pa = PagedArray::<f64>::create(ts, &path).unwrap();
        pa.set(7.5).unwrap();
        pa.flush().unwrap();

        pa.temp_close().unwrap();
        assert!(pa.is_temp_closed());

        // Reads reopen the tiled payload on demand, but leave the table handle
        // temp-closed until an explicit reopen.
        assert_eq!(pa.get_at(&[0, 0]).unwrap(), 7.5);
        assert!(pa.is_temp_closed());
        pa.reopen().unwrap();
        assert!(!pa.is_temp_closed());
    }

    #[test]
    fn temp_close_read_auto_reopens() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("auto_reopen.table");
        let ts = TiledShape::new(vec![4, 4], 8).unwrap();
        let mut pa = PagedArray::<f64>::create(ts, &path).unwrap();
        pa.set(3.0).unwrap();
        pa.flush().unwrap();

        pa.temp_close().unwrap();
        assert!(pa.is_temp_closed());

        // get() should transparently reopen tiled payload access.
        let data = pa.get().unwrap();
        assert!(data.iter().all(|&v| v == 3.0));
        assert!(pa.is_temp_closed());
        pa.reopen().unwrap();
        assert!(!pa.is_temp_closed());
    }

    #[test]
    fn persistent_plane_by_plane_round_trip_uses_tile_shape() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("plane_round_trip.table");
        let ts = TiledShape::with_tile_shape(vec![16, 16, 16], vec![8, 4, 2]).unwrap();
        let mut pa = PagedArray::<f32>::create(ts, &path).unwrap();

        for z in 0..16 {
            let plane = ArrayD::from_shape_fn(IxDyn(&[16, 16, 1]), |idx| {
                (idx[0] + idx[1] * 16 + z * 16 * 16) as f32
            });
            pa.put_slice(&plane, &[0, 0, z]).unwrap();
        }
        pa.flush().unwrap();

        let reopened = PagedArray::<f32>::open(&path).unwrap();
        assert_eq!(reopened.tile_shape(), &[8, 4, 2]);
        for z in 0..16 {
            let plane = reopened
                .get_slice(&[0, 0, z], &[16, 16, 1], &[1, 1, 1])
                .unwrap();
            for x in 0..16 {
                for y in 0..16 {
                    let expected = (x + y * 16 + z * 16 * 16) as f32;
                    assert_eq!(plane[[x, y, 0]], expected, "mismatch at [{x}, {y}, {z}]");
                }
            }
        }
    }

    #[test]
    fn persistent_bool_slice_round_trip_uses_packed_tiles() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bool_slice_round_trip.table");
        let ts = TiledShape::with_tile_shape(vec![8, 8, 4], vec![4, 4, 2]).unwrap();
        let mut pa = PagedArray::<bool>::create(ts, &path).unwrap();

        for z in 0..4 {
            let plane = ArrayD::from_shape_fn(IxDyn(&[8, 8, 1]), |idx| {
                let x = idx[0];
                let y = idx[1];
                (x + y + z) % 3 == 0
            });
            pa.put_slice(&plane, &[0, 0, z]).unwrap();
        }
        pa.flush().unwrap();

        let reopened = PagedArray::<bool>::open_with_cache(&path, 64).unwrap();
        let slice = reopened
            .get_slice(&[1, 2, 1], &[3, 2, 2], &[2, 1, 1])
            .unwrap();
        assert_eq!(slice.shape(), &[3, 2, 2]);
        for x in 0..3 {
            for y in 0..2 {
                for z in 0..2 {
                    let src_x = 1 + x * 2;
                    let src_y = 2 + y;
                    let src_z = 1 + z;
                    assert_eq!(slice[[x, y, z]], (src_x + src_y + src_z) % 3 == 0);
                }
            }
        }
    }

    #[test]
    fn creation_uses_the_explicit_cache_before_any_array_access() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("bounded_creation.table");
        let ts = TiledShape::with_tile_shape(vec![16, 16, 257], vec![8, 4, 1]).unwrap();
        let cache_bytes = 2 * 8 * 4 * std::mem::size_of::<f64>();
        assert!(PagedArray::<f64>::create_with_cache(ts.clone(), &path, 0).is_err());
        assert!(!path.exists());
        let mut pa = PagedArray::<f64>::create_with_cache(ts, &path, cache_bytes).unwrap();
        assert_eq!(pa.maximum_cache_size_pixels(), 64);
        assert_eq!(
            pa.tiled_io.borrow().as_ref().unwrap().cache_budget_bytes(),
            cache_bytes
        );

        let plane = ArrayD::from_shape_fn(IxDyn(&[16, 16, 1]), |index| {
            (index[0] * 16 + index[1]) as f64
        });
        pa.put_slice(&plane, &[0, 0, 256]).unwrap();
        pa.temp_close().unwrap();
        pa.reopen().unwrap();
        assert_eq!(pa.maximum_cache_size_pixels(), 64);
        assert!(pa.table.borrow().is_none());
        assert_eq!(
            pa.get_slice(&[0, 0, 256], &[16, 16, 1], &[1, 1, 1])
                .unwrap(),
            plane
        );
        assert_eq!(pa.get_at(&[15, 15, 0]).unwrap(), 0.0);
    }

    #[test]
    fn prepared_storage_accounts_files_and_retained_heap_without_table_rows() {
        let root = tempfile::tempdir().unwrap();
        for cache_bytes in [8, 80] {
            let path = root.path().join(format!("bool_{cache_bytes}"));
            let shape = TiledShape::with_tile_shape(vec![9, 5], vec![4, 2]).unwrap();
            let layout = PagedArray::<bool>::storage_layout(shape, cache_bytes).unwrap();
            let maximum_heap =
                PagedArray::<bool>::planned_persistent_heap_bytes(&layout, &path).unwrap();
            let mut array = PagedArray::<bool>::create_planned(&layout, &path).unwrap();
            assert!(array.table.borrow().is_none());
            let values =
                ArrayD::from_shape_fn(IxDyn(&[9, 5]), |index| (index[0] + index[1]) % 3 == 0);
            array.put_slice(&values, &[0, 0]).unwrap();
            assert_eq!(array.owned_persistent_heap_bytes().unwrap(), maximum_heap);
            assert!(array.owned_file_handles() <= layout.file_handles());
            array.flush().unwrap();
            let file_bytes = std::fs::read_dir(&path)
                .unwrap()
                .map(|entry| entry.unwrap().metadata().unwrap().len())
                .sum::<u64>();
            assert_eq!(file_bytes, layout.storage_bytes().unwrap() as u64);
            assert_eq!(
                std::fs::metadata(path.join("table.f0_TSM0")).unwrap().len(),
                9
            );
            let table = Table::open(TableOptions::new(&path)).unwrap();
            let cell = table.cell_accessor(0, COLUMN_NAME).unwrap();
            let Value::Array(casa_core::ArrayValue::Bool(actual)) = cell.value().unwrap().unwrap()
            else {
                panic!("boolean table cell")
            };
            assert_eq!(actual, &values);
            drop(table);
            array.temp_close().unwrap();
            assert!(array.is_temp_closed());
            array.reopen().unwrap();
            assert!(array.table.borrow().is_none());
            assert_eq!(array.get_slice(&[0, 0], &[9, 5], &[1, 1]).unwrap(), values);
            assert_eq!(array.owned_persistent_heap_bytes().unwrap(), maximum_heap);
        }
    }

    #[test]
    fn persistent_cache_size_in_tiles_round_trips() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache_limit.table");
        let ts = TiledShape::with_tile_shape(vec![16, 16, 16], vec![8, 4, 2]).unwrap();
        let mut pa = PagedArray::<f32>::create(ts, &path).unwrap();

        assert_eq!(
            pa.maximum_cache_size_pixels(),
            DEFAULT_TILED_ARRAY_CACHE_BYTES / std::mem::size_of::<f32>()
        );
        pa.set_cache_size_in_tiles(3).unwrap();
        assert_eq!(pa.maximum_cache_size_pixels(), 3 * 8 * 4 * 2);

        pa.temp_close().unwrap();
        pa.reopen().unwrap();
        assert_eq!(pa.maximum_cache_size_pixels(), 3 * 8 * 4 * 2);
    }

    #[test]
    fn persistent_zero_cache_rejection_preserves_budget_and_contents() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("zero_cache.table");
        let shape = TiledShape::with_tile_shape(vec![8, 8], vec![4, 4]).unwrap();
        let mut array = PagedArray::<f32>::create_with_cache(shape, &path, 64).unwrap();
        array.set(2.0).unwrap();
        let pixels = array.maximum_cache_size_pixels();
        assert!(array.set_maximum_cache_size_pixels(0).is_err());
        assert_eq!(array.maximum_cache_size_pixels(), pixels);
        assert!(array.set_cache_size_in_tiles(0).is_err());
        assert_eq!(array.maximum_cache_size_pixels(), pixels);
        assert_eq!(array.get_at(&[7, 7]).unwrap(), 2.0);
        array.temp_close().unwrap();
        assert!(array.set_maximum_cache_size_pixels(0).is_err());
        assert!(array.is_temp_closed());
        array.reopen().unwrap();
        assert_eq!(array.maximum_cache_size_pixels(), pixels);
        assert_eq!(array.get_at(&[7, 7]).unwrap(), 2.0);
        assert!(PagedArray::<f32>::open_with_cache(&path, 0).is_err());
    }

    #[test]
    fn borrowed_typed_windows_round_trip_without_result_array() {
        fn exercise<T: LatticeElement + TilePixel + PartialEq + std::fmt::Debug>(values: Vec<T>) {
            let directory = tempfile::tempdir().unwrap();
            let shape = TiledShape::with_tile_shape(vec![2, 3, 2], vec![2, 3, 1]).unwrap();
            let cache = 6 * std::mem::size_of::<T>();
            let mut array =
                PagedArray::<T>::create_with_cache(shape, directory.path().join("array"), cache)
                    .unwrap();
            array
                .write_slice_from(&[0, 0, 0], &[2, 3, 2], &values)
                .unwrap();
            array.flush().unwrap();
            array.temp_close().unwrap();
            let mut actual = vec![T::default(); values.len()];
            array
                .read_slice_into(&[0, 0, 0], &[2, 3, 2], &mut actual)
                .unwrap();
            assert_eq!(actual, values);
            assert!(
                array
                    .read_slice_into(&[0, 0, 1], &[2, 3, 2], &mut actual)
                    .is_err()
            );
            assert!(
                array
                    .read_slice_into(&[0, 0, 0], &[2, 3, 2], &mut actual[..11])
                    .is_err()
            );
        }

        exercise::<f32>((0..12).map(|n| n as f32 + 0.25).collect());
        exercise::<f64>((0..12).map(|n| n as f64 + 0.125).collect());
        exercise::<Complex32>(
            (0..12)
                .map(|n| Complex32::new(n as f32, -(n as f32)))
                .collect(),
        );
        exercise::<bool>((0..12).map(|n| n % 3 == 0).collect());
    }

    #[test]
    fn traversal_cache_scope_restores_explicit_cache_setting() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache_scope.table");
        let ts = TiledShape::with_tile_shape(vec![64, 64, 16], vec![8, 4, 2]).unwrap();
        let mut pa = PagedArray::<f32>::create(ts, &path).unwrap();
        pa.set_cache_size_in_tiles(1).unwrap();
        let original_pixels = pa.maximum_cache_size_pixels();

        {
            let mut iter = pa.traverse(TraversalSpec::lines(1));
            assert_eq!(pa.maximum_cache_size_pixels(), 16 * 8 * 4 * 2);
            let _ = iter.next().unwrap().unwrap();
        }

        assert_eq!(pa.maximum_cache_size_pixels(), original_pixels);
    }

    #[test]
    fn temp_close_scratch_is_noop() {
        let ts = TiledShape::new(vec![4], 4).unwrap();
        let mut pa = PagedArray::<f32>::new_scratch(ts).unwrap();
        pa.set(1.0).unwrap();
        pa.temp_close().unwrap();
        assert!(!pa.is_temp_closed());
        assert_eq!(pa.get_at(&[0]).unwrap(), 1.0);
    }

    #[test]
    fn strided_reads_skip_tiles_flush_keeps_temp_close_and_open_checks_schema() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("strided.table");
        let ts = TiledShape::with_tile_shape(vec![16, 16], vec![4, 4]).unwrap();
        let mut pa = PagedArray::<i32>::create_with_cache(ts, &path, 2 * 16 * 4).unwrap();
        let ramp = ArrayD::from_shape_fn(IxDyn(&[16, 16]), |i| (i[0] * 100 + i[1]) as i32);
        pa.put_slice(&ramp, &[0, 0]).unwrap();
        pa.put_at(777, &[12, 12]).unwrap();
        assert!(matches!(
            pa.put_at(1, &[16, 0]),
            Err(LatticeError::IndexOutOfBounds { .. })
        ));
        pa.temp_close().unwrap();
        pa.flush().unwrap();
        pa.temp_close().unwrap();
        assert!(pa.is_temp_closed() && pa.owned_file_handles() == 0);

        let reopened = PagedArray::<i32>::open_with_cache(&path, 2 * 16 * 4).unwrap();
        let corners = reopened.get_slice(&[0, 0], &[2, 2], &[12, 12]).unwrap();
        assert_eq!(corners, ndarray::array![[0, 12], [1200, 777]].into_dyn());
        assert_eq!(reopened.io_stats().lru_read_tiles, 4);
        assert_eq!(reopened.get_at(&[12, 12]).unwrap(), 777);

        let bad_path = dir.path().join("wrong_col.table");
        let layout = TiledArrayStorageLayout::new(
            &[4, 4],
            &[4, 4],
            PrimitiveType::Float32,
            false,
            0,
            "map",
            64,
        )
        .unwrap();
        TiledArrayStorage::create_planned_table(&bad_path, &layout).unwrap();
        assert!(PagedArray::<f32>::open(&bad_path).is_err());
    }
}
