// SPDX-License-Identifier: LGPL-3.0-or-later
//! Shared value model for all `casacore-*` crates.
//!
//! This module defines the scalar, array, and record value types that mirror
//! the C++ casacore type system. Every `casacore-*` crate that reads or writes
//! table data depends on these types as its currency for cell values, keyword
//! values, and record fields.
//!
//! ## Relationship to C++ casacore
//!
//! C++ casacore organises data around a small set of native types — `Bool`,
//! `uChar`, `Short`, `uShort`, `Int`, `uInt`, `Int64`, `Float`, `Double`,
//! `Complex`, `DComplex`, and `String` — combined with scalar vs. array rank.
//! The value model maps each of those types to an idiomatic Rust equivalent:
//!
//! | C++ casacore type | Rust type          | Variant              |
//! |-------------------|--------------------|----------------------|
//! | `Bool`            | `bool`             | `*::Bool`            |
//! | `uChar`           | `u8`               | `*::UInt8`           |
//! | `uShort`          | `u16`              | `*::UInt16`          |
//! | `uInt`            | `u32`              | `*::UInt32`          |
//! | `Short`           | `i16`              | `*::Int16`           |
//! | `Int`             | `i32`              | `*::Int32`           |
//! | `Int64`           | `i64`              | `*::Int64`           |
//! | `Float`           | `f32`              | `*::Float32`         |
//! | `Double`          | `f64`              | `*::Float64`         |
//! | `Complex`         | [`Complex32`]      | `*::Complex32`       |
//! | `DComplex`        | [`Complex64`]      | `*::Complex64`       |
//! | `String`          | [`String`]         | `*::String`          |
//!
//! ## Key types
//!
//! - [`ScalarValue`] — a single typed value (bool, integer, float, complex, or string).
//! - [`ArrayValue`] — an N-dimensional array backed by [`ndarray::ArrayD`].
//! - [`RecordValue`] — an ordered collection of named [`Value`] fields.
//! - [`Value`] — the top-level enum unifying scalars, arrays, records, and
//!   table references.
//!
//! Type metadata is captured by [`PrimitiveType`] and [`TypeTag`].
//!
//! ## Usage examples
//!
//! ```rust
//! use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
//!
//! // A single typed scalar — equivalent to a ScalarColumn<Double> cell value.
//! let scalar = ScalarValue::Float64(3.14);
//!
//! // A 1-D float array — equivalent to an ArrayColumn<Float> cell value.
//! let array = ArrayValue::from_f32_vec(vec![1.0, 2.0, 3.0]);
//!
//! // A record — equivalent to a C++ TableRecord or Record.
//! let mut record = RecordValue::default();
//! record.push(RecordField::new("pi", Value::Scalar(ScalarValue::Float64(3.14))));
//! record.upsert("n", Value::Scalar(ScalarValue::Int32(42)));
//! ```
pub use num_complex::{Complex32, Complex64};

use ndarray::Array1;
pub use ndarray::{Array2, Array3, ArrayD};

/// The primitive element type of a casacore value.
///
/// This is the type tag used throughout the casacore table system to identify
/// the element kind of scalar and array cell values. It corresponds directly
/// to the set of native C++ casacore types: `Bool`, `uChar`, `Short`,
/// `uShort`, `Int`, `uInt`, `Int64`, `Float`, `Double`, `Complex`,
/// `DComplex`, and `String`.
///
/// `PrimitiveType` records only the element kind; for the full type identity
/// (element kind plus scalar/array rank) see [`TypeTag`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum PrimitiveType {
    /// Boolean (`Bool` in C++ casacore). On-disk width: 1 byte for scalars (bit-packed for casacore arrays).
    Bool,
    /// Unsigned 8-bit integer (`uChar` in C++ casacore). On-disk width: 1 byte.
    UInt8,
    /// Unsigned 16-bit integer (`uShort` in C++ casacore). On-disk width: 2 bytes.
    UInt16,
    /// Unsigned 32-bit integer (`uInt` in C++ casacore). On-disk width: 4 bytes.
    UInt32,
    /// Signed 16-bit integer (`Short` in C++ casacore). On-disk width: 2 bytes.
    Int16,
    /// Signed 32-bit integer (`Int` in C++ casacore). On-disk width: 4 bytes.
    Int32,
    /// Signed 64-bit integer (`Int64` in C++ casacore). On-disk width: 8 bytes.
    Int64,
    /// 32-bit IEEE float (`Float` in C++ casacore). On-disk width: 4 bytes.
    Float32,
    /// 64-bit IEEE float (`Double` in C++ casacore). On-disk width: 8 bytes.
    Float64,
    /// 32-bit complex (two `f32` components; `Complex` in C++ casacore). On-disk width: 8 bytes.
    Complex32,
    /// 64-bit complex (two `f64` components; `DComplex` in C++ casacore). On-disk width: 16 bytes.
    Complex64,
    /// UTF-8 string (`String` in C++ casacore). Variable-width; no fixed on-disk size.
    String,
}

impl PrimitiveType {
    /// Returns the fixed on-disk byte width of this primitive type, if it is fixed-width.
    ///
    /// Returns `None` for [`PrimitiveType::String`], which is variable-width on disk.
    /// All other primitive types have a fixed serialised size; those sizes match the
    /// widths used by the C++ casacore AipsIO format.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use casa_core::PrimitiveType;
    ///
    /// assert_eq!(PrimitiveType::Float64.fixed_width_bytes(), Some(8));
    /// assert_eq!(PrimitiveType::Complex64.fixed_width_bytes(), Some(16));
    /// assert_eq!(PrimitiveType::String.fixed_width_bytes(), None);
    /// ```
    pub fn fixed_width_bytes(self) -> Option<usize> {
        match self {
            Self::Bool => Some(1),
            Self::UInt8 => Some(1),
            Self::UInt16 => Some(2),
            Self::UInt32 => Some(4),
            Self::Int16 => Some(2),
            Self::Int32 => Some(4),
            Self::Int64 => Some(8),
            Self::Float32 => Some(4),
            Self::Float64 => Some(8),
            Self::Complex32 => Some(8),
            Self::Complex64 => Some(16),
            Self::String => None,
        }
    }
}

/// Whether a value is a scalar or an N-dimensional array.
///
/// `ValueRank` is used as the rank component of a [`TypeTag`]. For the
/// three-way discrimination that also includes records, see [`ValueKind`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ValueRank {
    /// A single element with no array dimensions.
    Scalar,
    /// An N-dimensional array of zero or more elements.
    Array,
}

/// The complete on-disk type identity of a casacore value: element type plus rank.
///
/// A `TypeTag` is the (primitive type, rank) pair that uniquely identifies
/// how a value is stored in the casacore on-disk format. Codec and storage
/// helpers use `TypeTag` to select the correct serialisation path.
///
/// Cf. the type descriptor objects used internally by C++ casacore column and
/// keyword descriptors.
///
/// # Examples
///
/// ```rust
/// use casa_core::{PrimitiveType, TypeTag, ValueRank};
///
/// let tag = TypeTag::scalar(PrimitiveType::Float64);
/// assert_eq!(tag.primitive, PrimitiveType::Float64);
/// assert_eq!(tag.rank, ValueRank::Scalar);
/// ```
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct TypeTag {
    /// The element type.
    pub primitive: PrimitiveType,
    /// Whether the value is a scalar or an array.
    pub rank: ValueRank,
}

impl TypeTag {
    /// Creates a [`TypeTag`] for a scalar value of the given primitive type.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use casa_core::{PrimitiveType, TypeTag, ValueRank};
    ///
    /// let tag = TypeTag::scalar(PrimitiveType::Int32);
    /// assert_eq!(tag.rank, ValueRank::Scalar);
    /// ```
    pub const fn scalar(primitive: PrimitiveType) -> Self {
        Self {
            primitive,
            rank: ValueRank::Scalar,
        }
    }

    /// Creates a [`TypeTag`] for an array value of the given primitive type.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use casa_core::{PrimitiveType, TypeTag, ValueRank};
    ///
    /// let tag = TypeTag::array(PrimitiveType::Float32);
    /// assert_eq!(tag.rank, ValueRank::Array);
    /// ```
    pub const fn array(primitive: PrimitiveType) -> Self {
        Self {
            primitive,
            rank: ValueRank::Array,
        }
    }
}

/// The broad kind of a [`Value`]: scalar, array, record, or table reference.
///
/// `ValueKind` extends [`ValueRank`] with variants for record-typed values
/// and table references. Records and table references have no [`TypeTag`]
/// because they do not have a single primitive element type.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum ValueKind {
    /// A single typed scalar value.
    Scalar,
    /// An N-dimensional typed array.
    Array,
    /// An ordered collection of named [`Value`] fields (a record).
    Record,
    /// A reference to another casacore table, typically a subtable.
    TableRef,
}

/// A runtime container for a single typed scalar value.
///
/// Each variant wraps the Rust-native equivalent of the corresponding C++
/// casacore type. `ScalarValue` is the Rust counterpart of a cell read from a
/// C++ `ScalarColumn<T>`.
///
/// The active variant determines the [`PrimitiveType`] and therefore the
/// on-disk encoding. Use [`ScalarValue::primitive_type`] or
/// [`ScalarValue::type_tag`] to inspect it without pattern-matching.
///
/// # Examples
///
/// ```rust
/// use casa_core::{PrimitiveType, ScalarValue};
///
/// let v = ScalarValue::Float64(2.718);
/// assert_eq!(v.primitive_type(), PrimitiveType::Float64);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub enum ScalarValue {
    /// Boolean scalar (`Bool` in C++ casacore).
    Bool(bool),
    /// Unsigned 8-bit integer scalar (`uChar` in C++ casacore).
    UInt8(u8),
    /// Unsigned 16-bit integer scalar (`uShort` in C++ casacore).
    UInt16(u16),
    /// Unsigned 32-bit integer scalar (`uInt` in C++ casacore).
    UInt32(u32),
    /// Signed 16-bit integer scalar (`Short` in C++ casacore).
    Int16(i16),
    /// Signed 32-bit integer scalar (`Int` in C++ casacore).
    Int32(i32),
    /// Signed 64-bit integer scalar (`Int64` in C++ casacore).
    Int64(i64),
    /// 32-bit float scalar (`Float` in C++ casacore).
    Float32(f32),
    /// 64-bit float scalar (`Double` in C++ casacore).
    Float64(f64),
    /// 32-bit complex scalar (`Complex` in C++ casacore).
    Complex32(Complex32),
    /// 64-bit complex scalar (`DComplex` in C++ casacore).
    Complex64(Complex64),
    /// UTF-8 string scalar (`String` in C++ casacore).
    String(String),
}

impl ScalarValue {
    /// Returns the [`PrimitiveType`] tag for this scalar value.
    ///
    /// The result is determined entirely by the active variant, so no
    /// inspection of the wrapped value is required.
    pub fn primitive_type(&self) -> PrimitiveType {
        match self {
            Self::Bool(_) => PrimitiveType::Bool,
            Self::UInt8(_) => PrimitiveType::UInt8,
            Self::UInt16(_) => PrimitiveType::UInt16,
            Self::UInt32(_) => PrimitiveType::UInt32,
            Self::Int16(_) => PrimitiveType::Int16,
            Self::Int32(_) => PrimitiveType::Int32,
            Self::Int64(_) => PrimitiveType::Int64,
            Self::Float32(_) => PrimitiveType::Float32,
            Self::Float64(_) => PrimitiveType::Float64,
            Self::Complex32(_) => PrimitiveType::Complex32,
            Self::Complex64(_) => PrimitiveType::Complex64,
            Self::String(_) => PrimitiveType::String,
        }
    }

    /// Returns the full [`TypeTag`] (primitive type + scalar rank) for this value.
    ///
    /// Equivalent to `TypeTag::scalar(self.primitive_type())`.
    pub fn type_tag(&self) -> TypeTag {
        TypeTag::scalar(self.primitive_type())
    }

    /// Compares two scalar values for sorting purposes.
    ///
    /// Returns `Some(Ordering)` for all types with a total order: booleans,
    /// integers, and strings use their natural [`Ord`] ordering; floats use
    /// [`f32::total_cmp`] / [`f64::total_cmp`] for IEEE-correct ordering
    /// (including NaN).
    ///
    /// Returns `None` for [`Complex32`] and [`Complex64`] (which have no
    /// natural total order) or when the two values have different types.
    ///
    /// C++ casacore rejects complex columns as sort keys at runtime; this
    /// method mirrors that constraint.
    pub fn sort_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        match (self, other) {
            (Self::Bool(a), Self::Bool(b)) => Some(a.cmp(b)),
            (Self::UInt8(a), Self::UInt8(b)) => Some(a.cmp(b)),
            (Self::UInt16(a), Self::UInt16(b)) => Some(a.cmp(b)),
            (Self::UInt32(a), Self::UInt32(b)) => Some(a.cmp(b)),
            (Self::Int16(a), Self::Int16(b)) => Some(a.cmp(b)),
            (Self::Int32(a), Self::Int32(b)) => Some(a.cmp(b)),
            (Self::Int64(a), Self::Int64(b)) => Some(a.cmp(b)),
            (Self::Float32(a), Self::Float32(b)) => Some(a.total_cmp(b)),
            (Self::Float64(a), Self::Float64(b)) => Some(a.total_cmp(b)),
            (Self::String(a), Self::String(b)) => Some(a.cmp(b)),
            // Complex types have no total order.
            (Self::Complex32(_), Self::Complex32(_)) | (Self::Complex64(_), Self::Complex64(_)) => {
                None
            }
            // Type mismatch.
            _ => None,
        }
    }
}

/// An N-dimensional typed array value.
///
/// Each variant wraps an [`ArrayD<T>`] whose element type corresponds to a
/// C++ casacore native type. `ArrayValue` is the Rust counterpart of a cell
/// read from a C++ `ArrayColumn<T>`, or of a C++ `Array<T>` value stored as
/// a keyword.
///
/// The number of dimensions and shape are determined by the inner `ArrayD`
/// and can be inspected with [`ArrayValue::ndim`] and [`ArrayValue::shape`]
/// without unwrapping the variant.
///
/// # Constructing 1-D arrays
///
/// The `from_*_vec` factory methods are the most convenient way to build a
/// 1-D `ArrayValue` from a `Vec`. For higher-dimensional arrays, construct an
/// [`ArrayD`] directly and wrap it in the appropriate variant.
///
/// # Examples
///
/// ```rust
/// use casa_core::{ArrayValue, PrimitiveType};
///
/// let arr = ArrayValue::from_f64_vec(vec![1.0, 2.0, 3.0]);
/// assert_eq!(arr.primitive_type(), PrimitiveType::Float64);
/// assert_eq!(arr.shape(), &[3]);
/// ```
#[derive(Debug, Clone, PartialEq)]
pub enum ArrayValue {
    /// Boolean array (`Array<Bool>` in C++ casacore).
    Bool(ArrayD<bool>),
    /// Unsigned 8-bit integer array (`Array<uChar>` in C++ casacore).
    UInt8(ArrayD<u8>),
    /// Unsigned 16-bit integer array (`Array<uShort>` in C++ casacore).
    UInt16(ArrayD<u16>),
    /// Unsigned 32-bit integer array (`Array<uInt>` in C++ casacore).
    UInt32(ArrayD<u32>),
    /// Signed 16-bit integer array (`Array<Short>` in C++ casacore).
    Int16(ArrayD<i16>),
    /// Signed 32-bit integer array (`Array<Int>` in C++ casacore).
    Int32(ArrayD<i32>),
    /// Signed 64-bit integer array (`Array<Int64>` in C++ casacore).
    Int64(ArrayD<i64>),
    /// 32-bit float array (`Array<Float>` in C++ casacore).
    Float32(ArrayD<f32>),
    /// 64-bit float array (`Array<Double>` in C++ casacore).
    Float64(ArrayD<f64>),
    /// 32-bit complex array (`Array<Complex>` in C++ casacore).
    Complex32(ArrayD<Complex32>),
    /// 64-bit complex array (`Array<DComplex>` in C++ casacore).
    Complex64(ArrayD<Complex64>),
    /// UTF-8 string array (`Array<String>` in C++ casacore).
    String(ArrayD<String>),
}

impl ArrayValue {
    /// Checked logical heap bytes owned by this array, including its
    /// element storage and any dynamic shape and stride words.
    #[doc(hidden)]
    pub fn retained_heap_bytes(&self) -> Option<usize> {
        array_retained_heap_bytes(self)
    }

    /// Returns the [`PrimitiveType`] tag for the elements of this array.
    ///
    /// The result is determined entirely by the active variant.
    pub fn primitive_type(&self) -> PrimitiveType {
        match self {
            Self::Bool(_) => PrimitiveType::Bool,
            Self::UInt8(_) => PrimitiveType::UInt8,
            Self::UInt16(_) => PrimitiveType::UInt16,
            Self::UInt32(_) => PrimitiveType::UInt32,
            Self::Int16(_) => PrimitiveType::Int16,
            Self::Int32(_) => PrimitiveType::Int32,
            Self::Int64(_) => PrimitiveType::Int64,
            Self::Float32(_) => PrimitiveType::Float32,
            Self::Float64(_) => PrimitiveType::Float64,
            Self::Complex32(_) => PrimitiveType::Complex32,
            Self::Complex64(_) => PrimitiveType::Complex64,
            Self::String(_) => PrimitiveType::String,
        }
    }

    /// Returns the full [`TypeTag`] (primitive type + array rank) for this value.
    ///
    /// Equivalent to `TypeTag::array(self.primitive_type())`.
    pub fn type_tag(&self) -> TypeTag {
        TypeTag::array(self.primitive_type())
    }

    /// Returns the total number of elements across all dimensions.
    ///
    /// Delegates to [`ArrayD::len`] on the inner array.
    pub fn len(&self) -> usize {
        match self {
            Self::Bool(v) => v.len(),
            Self::UInt8(v) => v.len(),
            Self::UInt16(v) => v.len(),
            Self::UInt32(v) => v.len(),
            Self::Int16(v) => v.len(),
            Self::Int32(v) => v.len(),
            Self::Int64(v) => v.len(),
            Self::Float32(v) => v.len(),
            Self::Float64(v) => v.len(),
            Self::Complex32(v) => v.len(),
            Self::Complex64(v) => v.len(),
            Self::String(v) => v.len(),
        }
    }

    /// Returns `true` if the array contains no elements.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    /// Returns the number of dimensions (axes) of the array.
    ///
    /// A 1-D array returns `1`, a 2-D array returns `2`, and so on.
    /// Delegates to [`ArrayD::ndim`] on the inner array.
    pub fn ndim(&self) -> usize {
        match self {
            Self::Bool(v) => v.ndim(),
            Self::UInt8(v) => v.ndim(),
            Self::UInt16(v) => v.ndim(),
            Self::UInt32(v) => v.ndim(),
            Self::Int16(v) => v.ndim(),
            Self::Int32(v) => v.ndim(),
            Self::Int64(v) => v.ndim(),
            Self::Float32(v) => v.ndim(),
            Self::Float64(v) => v.ndim(),
            Self::Complex32(v) => v.ndim(),
            Self::Complex64(v) => v.ndim(),
            Self::String(v) => v.ndim(),
        }
    }

    /// Returns the shape (size along each dimension) of the array.
    ///
    /// The returned slice has length equal to [`ArrayValue::ndim`].
    /// Delegates to [`ArrayD::shape`] on the inner array.
    pub fn shape(&self) -> &[usize] {
        match self {
            Self::Bool(v) => v.shape(),
            Self::UInt8(v) => v.shape(),
            Self::UInt16(v) => v.shape(),
            Self::UInt32(v) => v.shape(),
            Self::Int16(v) => v.shape(),
            Self::Int32(v) => v.shape(),
            Self::Int64(v) => v.shape(),
            Self::Float32(v) => v.shape(),
            Self::Float64(v) => v.shape(),
            Self::Complex32(v) => v.shape(),
            Self::Complex64(v) => v.shape(),
            Self::String(v) => v.shape(),
        }
    }

    /// Constructs a 1-D [`ArrayValue::Bool`] from a `Vec<bool>`.
    ///
    /// The vector is converted to a rank-1 [`ArrayD`] using
    /// [`ndarray::Array1::from_vec`] followed by `.into_dyn()`. The resulting
    /// array has shape `[values.len()]`.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use casa_core::ArrayValue;
    ///
    /// let arr = ArrayValue::from_bool_vec(vec![true, false, true]);
    /// assert_eq!(arr.shape(), &[3]);
    /// ```
    pub fn from_bool_vec(values: Vec<bool>) -> Self {
        Self::Bool(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::UInt8`] from a `Vec<u8>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_u8_vec(values: Vec<u8>) -> Self {
        Self::UInt8(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::UInt16`] from a `Vec<u16>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_u16_vec(values: Vec<u16>) -> Self {
        Self::UInt16(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::UInt32`] from a `Vec<u32>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_u32_vec(values: Vec<u32>) -> Self {
        Self::UInt32(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::Int16`] from a `Vec<i16>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_i16_vec(values: Vec<i16>) -> Self {
        Self::Int16(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::Int32`] from a `Vec<i32>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_i32_vec(values: Vec<i32>) -> Self {
        Self::Int32(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::Int64`] from a `Vec<i64>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_i64_vec(values: Vec<i64>) -> Self {
        Self::Int64(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::Float32`] from a `Vec<f32>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_f32_vec(values: Vec<f32>) -> Self {
        Self::Float32(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::Float64`] from a `Vec<f64>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_f64_vec(values: Vec<f64>) -> Self {
        Self::Float64(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::Complex32`] from a `Vec<Complex32>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_complex32_vec(values: Vec<Complex32>) -> Self {
        Self::Complex32(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::Complex64`] from a `Vec<Complex64>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_complex64_vec(values: Vec<Complex64>) -> Self {
        Self::Complex64(vec_to_arrayd(values))
    }

    /// Constructs a 1-D [`ArrayValue::String`] from a `Vec<String>`.
    ///
    /// See [`from_bool_vec`](Self::from_bool_vec) for details.
    pub fn from_string_vec(values: Vec<String>) -> Self {
        Self::String(vec_to_arrayd(values))
    }
}

fn vec_to_arrayd<T>(mut values: Vec<T>) -> ArrayD<T> {
    if values.capacity() > values.len() {
        values.shrink_to_fit();
    }
    Array1::from_vec(values).into_dyn()
}

/// A single named field within a [`RecordValue`].
///
/// A `RecordField` pairs a name with an arbitrary [`Value`], mirroring the
/// named-field concept of C++ `RecordFieldPtr` and `RecordDesc`. Fields are
/// stored in insertion order inside a [`RecordValue`].
#[derive(Debug, Clone, PartialEq)]
pub struct RecordField {
    /// The field name as it appears in the on-disk record descriptor.
    pub name: String,
    /// The field value, which may itself be a scalar, array, or nested record.
    pub value: Value,
}

impl RecordField {
    /// Creates a new `RecordField` with the given name and value.
    ///
    /// The `name` parameter accepts anything that implements `Into<String>`,
    /// so both `&str` and `String` are accepted.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use casa_core::{RecordField, ScalarValue, Value};
    ///
    /// let field = RecordField::new("answer", Value::Scalar(ScalarValue::Int32(42)));
    /// assert_eq!(field.name, "answer");
    /// ```
    pub fn new(name: impl Into<String>, value: Value) -> Self {
        Self {
            name: name.into(),
            value,
        }
    }
}

/// Side-car casacore `RecordDesc` / `RecordType` metadata allocated only when
/// a [`RecordValue`] uses non-default layout (`Fixed`), field comments, or
/// non-default (`!= [-1]`) array descriptor shapes.
///
/// Entries in `comments` and `fixed_array_shapes` are kept sorted by field
/// name (with no duplicates and no empty comment strings) so lookups are
/// `O(log k)`, equality is independent of insertion order, and field reordering
/// via [`RecordValue::fields_mut`] keeps metadata attached to its field.
#[derive(Debug, Clone, PartialEq, Default)]
struct RecordMetadata {
    /// `true` for casacore `RecordInterface::Fixed` (`0`), `false` for `Variable` (`1`).
    is_fixed: bool,
    /// Non-empty per-field descriptor comments, sorted by field name.
    comments: Vec<(String, String)>,
    /// Non-default `RecordDesc` array shapes (anything other than `[-1]`), sorted by field name.
    fixed_array_shapes: Vec<(String, Vec<i32>)>,
}

impl RecordMetadata {
    fn is_default(&self) -> bool {
        !self.is_fixed && self.comments.is_empty() && self.fixed_array_shapes.is_empty()
    }

    fn retained_heap_bytes(&self) -> Option<usize> {
        let mut bytes = size_of::<Self>()
            .checked_add(
                self.comments
                    .capacity()
                    .checked_mul(size_of::<(String, String)>())?,
            )?
            .checked_add(
                self.fixed_array_shapes
                    .capacity()
                    .checked_mul(size_of::<(String, Vec<i32>)>())?,
            )?;
        for (name, comment) in &self.comments {
            bytes = bytes
                .checked_add(name.capacity())?
                .checked_add(comment.capacity())?;
        }
        for (name, shape) in &self.fixed_array_shapes {
            bytes = bytes
                .checked_add(name.capacity())?
                .checked_add(shape.capacity().checked_mul(size_of::<i32>())?)?;
        }
        Some(bytes)
    }
}

/// An ordered collection of named [`Value`] fields.
///
/// `RecordValue` is the Rust equivalent of C++ casacore's `TableRecord` and
/// `Record` types. It is used to represent:
///
/// - Table keyword sets (the metadata attached to a table or column).
/// - Record-typed column cell values.
/// - Nested records within other records.
///
/// Fields are stored in insertion order. Lookup by name is O(n); for typical
/// casacore keyword sets this is not a performance concern.
///
/// ## Descriptor metadata and retained storage
///
/// Optional casacore `RecordType` (`Fixed` vs `Variable`), per-field
/// descriptor comments, and non-default (`!= [-1]`) fixed array shapes are
/// stored in a boxed side-car (`Option<Box<RecordMetadata>>`, 8 bytes inline
/// on 64-bit targets) rather than on [`RecordField`]. Standard `Variable`
/// records with no comments and no fixed array shapes perform **zero** extra
/// heap allocations and retain `0` extra bytes. When present, metadata is
/// canonically cleared back to `None` whenever the last non-default attribute
/// is removed.
///
/// [`PartialEq`] compares both `fields` and descriptor metadata (layout flag,
/// field comments, and fixed array shapes) so metadata loss is never hidden
/// by equality assertions.
///
/// Field comments are stored separately from application fields named
/// `"comment"`.
///
/// # Examples
///
/// ```rust
/// use casa_core::{RecordField, RecordValue, ScalarValue, Value};
///
/// let mut record = RecordValue::default();
/// record.push(RecordField::new("freq", Value::Scalar(ScalarValue::Float64(1.4e9))));
/// record.upsert("freq", Value::Scalar(ScalarValue::Float64(1.5e9))); // replaces
///
/// assert_eq!(record.len(), 1);
/// ```
#[derive(Debug, Clone, PartialEq, Default)]
pub struct RecordValue {
    fields: Vec<RecordField>,
    metadata: Option<Box<RecordMetadata>>,
}

impl RecordValue {
    /// Creates a `RecordValue` from an existing vector of [`RecordField`]s.
    ///
    /// Field order is preserved. The record starts with `Variable` layout,
    /// no field comments, and no fixed array shapes (`0` metadata heap
    /// allocations). If you need an empty record, prefer `RecordValue::default()`.
    pub fn new(fields: Vec<RecordField>) -> Self {
        Self {
            fields,
            metadata: None,
        }
    }

    /// Returns a slice of all fields in insertion order.
    pub fn fields(&self) -> &[RecordField] {
        &self.fields
    }

    /// Returns a mutable slice of all fields in insertion order.
    ///
    /// This allows in-place mutation or reordering of existing fields but does
    /// not allow adding or removing fields. Use [`push`](Self::push) or
    /// [`upsert`](Self::upsert) to add fields, and [`rename_field`](Self::rename_field)
    /// to rename a field so any attached comment or fixed array shape moves
    /// with it.
    ///
    /// Field comments and fixed array shapes are keyed by field name, so
    /// reordering via `swap`, `reverse`, or `sort_*` preserves metadata on
    /// the matching fields. Mutating [`RecordField::name`] directly detaches
    /// metadata under the old name, and replacing a fixed-shape array with a
    /// non-conforming shape is rejected when encoding to casacore format.
    pub fn fields_mut(&mut self) -> &mut [RecordField] {
        &mut self.fields
    }

    /// Consumes the `RecordValue` and returns the underlying field vector.
    ///
    /// Any descriptor metadata (`Fixed` layout, field comments, and fixed
    /// array shapes) is dropped.
    pub fn into_fields(self) -> Vec<RecordField> {
        self.fields
    }

    /// Appends `field` to the end of the record without checking for duplicates.
    ///
    /// If a field with the same name already exists, both will be present.
    /// Use [`upsert`](Self::upsert) if you want update-or-insert semantics.
    pub fn push(&mut self, field: RecordField) {
        self.fields.push(field);
    }

    /// Returns the number of fields in the record.
    pub fn len(&self) -> usize {
        self.fields.len()
    }

    /// Returns `true` if the record contains no fields.
    pub fn is_empty(&self) -> bool {
        self.fields.is_empty()
    }

    /// Returns `true` if this record uses casacore's `Fixed` layout
    /// (`RecordInterface::Fixed = 0`); returns `false` for `Variable` (`1`).
    pub fn is_fixed(&self) -> bool {
        self.metadata.as_deref().is_some_and(|meta| meta.is_fixed)
    }

    /// Sets whether this record uses casacore's `Fixed` layout.
    ///
    /// Setting `false` clears the flag and frees the metadata side-car if no
    /// comments or fixed array shapes remain.
    pub fn set_fixed(&mut self, fixed: bool) {
        if fixed {
            self.metadata_mut().is_fixed = true;
        } else if let Some(meta) = self.metadata.as_deref_mut() {
            meta.is_fixed = false;
            self.prune_empty_metadata();
        }
    }

    /// Returns the casacore `RecordDesc` comment attached to field `name`, if any.
    ///
    /// Descriptor comments are independent of any application field literally
    /// named `"comment"`.
    pub fn field_comment(&self, name: &str) -> Option<&str> {
        let meta = self.metadata.as_deref()?;
        let idx = find_sorted_key(&meta.comments, name)?;
        Some(meta.comments[idx].1.as_str())
    }

    /// Sets or clears the casacore `RecordDesc` comment for the field named `name`.
    ///
    /// Returns `true` if a field named `name` exists and its comment was updated,
    /// or `false` if no such field exists (leaving metadata unchanged). Passing
    /// an empty string removes any stored comment and frees the metadata side-car
    /// if no non-default metadata remains.
    pub fn set_field_comment(&mut self, name: &str, comment: impl Into<String>) -> bool {
        if !self.fields.iter().any(|field| field.name == name) {
            return false;
        }
        let comment = comment.into();
        if comment.is_empty() {
            if let Some(meta) = self.metadata.as_deref_mut() {
                remove_sorted_key(&mut meta.comments, name);
                self.prune_empty_metadata();
            }
        } else {
            let meta = self.metadata_mut();
            set_sorted_key(&mut meta.comments, name, comment);
        }
        true
    }

    /// Returns the non-default casacore `RecordDesc` array shape stored for
    /// field `name`, if any (`None` means the standard variable shape `[-1]`).
    pub fn fixed_array_shape(&self, name: &str) -> Option<&[i32]> {
        let meta = self.metadata.as_deref()?;
        let idx = find_sorted_key(&meta.fixed_array_shapes, name)?;
        Some(meta.fixed_array_shapes[idx].1.as_slice())
    }

    /// Sets or clears the casacore `RecordDesc` array shape for the array field
    /// named `name`.
    ///
    /// Returns `true` if a [`Value::Array`] field named `name` exists and its
    /// descriptor shape was updated, or `false` otherwise. Passing `None` or
    /// `Some(vec![-1])` restores the standard variable shape and frees the
    /// metadata side-car if no non-default metadata remains.
    pub fn set_fixed_array_shape(&mut self, name: &str, shape: Option<Vec<i32>>) -> bool {
        if !self
            .fields
            .iter()
            .any(|field| field.name == name && matches!(field.value, Value::Array(_)))
        {
            return false;
        }
        match shape {
            Some(dims) if dims.as_slice() != [-1] => {
                let meta = self.metadata_mut();
                set_sorted_key(&mut meta.fixed_array_shapes, name, dims);
            }
            None | Some(_) => {
                if let Some(meta) = self.metadata.as_deref_mut() {
                    remove_sorted_key(&mut meta.fixed_array_shapes, name);
                    self.prune_empty_metadata();
                }
            }
        }
        true
    }

    /// Iterates over `(field_name, comment)` pairs for non-empty field comments
    /// in sorted field-name order.
    pub fn field_comments(&self) -> impl Iterator<Item = (&str, &str)> {
        self.metadata
            .as_deref()
            .into_iter()
            .flat_map(|meta| meta.comments.iter())
            .map(|(name, comment)| (name.as_str(), comment.as_str()))
    }

    /// Iterates over `(field_name, shape)` pairs for non-default `RecordDesc`
    /// array shapes in sorted field-name order.
    pub fn fixed_array_shapes(&self) -> impl Iterator<Item = (&str, &[i32])> {
        self.metadata
            .as_deref()
            .into_iter()
            .flat_map(|meta| meta.fixed_array_shapes.iter())
            .map(|(name, shape)| (name.as_str(), shape.as_slice()))
    }

    fn metadata_mut(&mut self) -> &mut RecordMetadata {
        self.metadata.get_or_insert_with(Box::default)
    }

    fn prune_empty_metadata(&mut self) {
        if self
            .metadata
            .as_deref()
            .is_some_and(RecordMetadata::is_default)
        {
            self.metadata = None;
        }
    }

    /// Return the checked logical heap bytes owned by this record.
    ///
    /// This hidden support API is used by bounded resource owners that retain
    /// parsed casacore metadata. It charges vector capacity, string capacity,
    /// ndarray element storage, dynamic shape/stride words, and (when present)
    /// the boxed `RecordMetadata` side-car and its vector/string/shape
    /// capacities exactly once; allocator headers and implementation-specific
    /// collection control bytes are outside the projection. Standard
    /// `Variable` records without comments or fixed array shapes incur zero
    /// metadata heap bytes.
    #[doc(hidden)]
    pub fn retained_heap_bytes(&self) -> Option<usize> {
        record_retained_heap_bytes(self)
    }

    /// Returns a shared reference to the value of the first field named `name`.
    ///
    /// Returns `None` if no field with that name exists. If duplicate field
    /// names are present (see [`push`](Self::push)), only the first match is
    /// returned.
    pub fn get(&self, name: &str) -> Option<&Value> {
        self.fields
            .iter()
            .find(|field| field.name == name)
            .map(|field| &field.value)
    }

    /// Returns a mutable reference to the value of the first field named `name`.
    ///
    /// Returns `None` if no field with that name exists.
    pub fn get_mut(&mut self, name: &str) -> Option<&mut Value> {
        self.fields
            .iter_mut()
            .find(|field| field.name == name)
            .map(|field| &mut field.value)
    }

    /// Updates the value of an existing field, or inserts a new field if none exists.
    ///
    /// If a field named `name` already exists, its value is replaced in place
    /// and any attached field comment is preserved (matching C++
    /// `TableRecord::define`). A stored fixed array shape is kept only when the
    /// replacement is a conforming [`Value::Array`]. Otherwise a new
    /// [`RecordField`] is appended.
    ///
    /// # Examples
    ///
    /// ```rust
    /// use casa_core::{RecordValue, ScalarValue, Value};
    ///
    /// let mut record = RecordValue::default();
    /// record.upsert("n", Value::Scalar(ScalarValue::Int32(1)));
    /// record.upsert("n", Value::Scalar(ScalarValue::Int32(2))); // replaces
    /// assert_eq!(record.len(), 1);
    /// assert_eq!(record.get("n"), Some(&Value::Scalar(ScalarValue::Int32(2))));
    /// ```
    pub fn upsert(&mut self, name: impl Into<String> + AsRef<str>, value: Value) {
        let key = name.as_ref();
        if let Some(existing) = self.fields.iter_mut().find(|field| field.name == key) {
            let mut prune = false;
            if let Some(meta) = self.metadata.as_deref_mut()
                && let Some(idx) = find_sorted_key(&meta.fixed_array_shapes, key)
            {
                let keep = matches!(
                    &value,
                    Value::Array(av) if array_matches_fixed_shape(&meta.fixed_array_shapes[idx].1, av)
                );
                if !keep {
                    meta.fixed_array_shapes.remove(idx);
                    prune = meta.is_default();
                }
            }
            if prune {
                self.metadata = None;
            }
            existing.value = value;
            return;
        }
        self.fields.push(RecordField::new(name, value));
    }

    /// Remove the first field named `name`, returning its value.
    ///
    /// Also removes any attached comment or fixed array shape if no remaining
    /// field shares `name`, freeing the metadata side-car when it becomes
    /// empty. Returns `None` if no field with that name exists. Cf. C++
    /// `RecordInterface::removeField`.
    pub fn remove(&mut self, name: &str) -> Option<Value> {
        let pos = self.fields.iter().position(|f| f.name == name)?;
        let removed = self.fields.remove(pos).value;
        let mut prune = false;
        if let Some(meta) = self.metadata.as_deref_mut()
            && !self.fields.iter().any(|field| field.name == name)
        {
            remove_sorted_key(&mut meta.comments, name);
            remove_sorted_key(&mut meta.fixed_array_shapes, name);
            prune = meta.is_default();
        }
        if prune {
            self.metadata = None;
        }
        Some(removed)
    }

    /// Rename the first field named `old_name` to `new_name`.
    ///
    /// Moves any attached comment or fixed array shape with the field when no
    /// other field still has `old_name` (matching C++
    /// `RecordDescRep::renameField`). Returns `true` if the field was found
    /// and renamed, or `false` if no field with `old_name` exists or if a
    /// distinct field named `new_name` already exists.
    pub fn rename_field(&mut self, old_name: &str, new_name: impl Into<String>) -> bool {
        let Some(pos) = self.fields.iter().position(|f| f.name == old_name) else {
            return false;
        };
        let new_name = new_name.into();
        if old_name != new_name {
            if self.fields.iter().any(|f| f.name == new_name) {
                return false;
            }
            self.fields[pos].name = new_name;
            if self.metadata.is_some() && !self.fields.iter().any(|f| f.name == old_name) {
                let target = self.fields[pos].name.as_str();
                if let Some(meta) = self.metadata.as_deref_mut() {
                    rename_sorted_key(&mut meta.comments, old_name, target);
                    rename_sorted_key(&mut meta.fixed_array_shapes, old_name, target);
                }
            }
        }
        true
    }
}

impl From<Vec<RecordField>> for RecordValue {
    /// Converts a `Vec<RecordField>` into a `RecordValue`, preserving field order.
    fn from(fields: Vec<RecordField>) -> Self {
        Self {
            fields,
            metadata: None,
        }
    }
}

/// The top-level value type for casacore table cells and keywords.
///
/// A `Value` is either a single typed scalar ([`ScalarValue`]), an
/// N-dimensional typed array ([`ArrayValue`]), a casacore table reference, or
/// a named-field record ([`RecordValue`]). This mirrors the value kinds used by
/// C++ casacore table cells and keyword records, including `TpTable`
/// references between tables.
///
/// `From` implementations allow `ScalarValue`, `ArrayValue`, and `RecordValue`
/// to be converted into `Value` with `.into()`. Use [`Value::table_ref`] to
/// construct a [`Value::TableRef`] explicitly.
///
/// # Examples
///
/// ```rust
/// use casa_core::{ScalarValue, Value, ValueKind};
///
/// let v: Value = ScalarValue::Int32(7).into();
/// assert_eq!(v.kind(), ValueKind::Scalar);
/// assert!(v.type_tag().is_some());
/// ```
#[derive(Debug, Clone, PartialEq)]
pub enum Value {
    /// A single typed scalar value.
    Scalar(ScalarValue),
    /// An N-dimensional typed array value.
    Array(ArrayValue),
    /// An ordered collection of named fields.
    Record(RecordValue),
    /// A reference to another casacore table.
    ///
    /// C++ casacore stores these in `TableRecord` values as `TpTable` fields.
    TableRef(String),
}

impl Value {
    /// Creates a table-reference value from a relative or absolute table path.
    pub fn table_ref(path: impl Into<String>) -> Self {
        Self::TableRef(path.into())
    }

    /// Returns the [`ValueKind`] of this value.
    pub fn kind(&self) -> ValueKind {
        match self {
            Self::Scalar(_) => ValueKind::Scalar,
            Self::Array(_) => ValueKind::Array,
            Self::Record(_) => ValueKind::Record,
            Self::TableRef(_) => ValueKind::TableRef,
        }
    }

    /// Returns the [`TypeTag`] for this value, if one exists.
    ///
    /// Returns `Some` for scalar and array values, and `None` for record values
    /// and table references because they do not have a single primitive element
    /// type.
    pub fn type_tag(&self) -> Option<TypeTag> {
        match self {
            Self::Scalar(v) => Some(v.type_tag()),
            Self::Array(v) => Some(v.type_tag()),
            Self::Record(_) | Self::TableRef(_) => None,
        }
    }

    /// Returns the referenced table path for `Value::TableRef`.
    pub fn as_table_ref(&self) -> Option<&str> {
        match self {
            Self::TableRef(path) => Some(path.as_str()),
            _ => None,
        }
    }
}

fn record_retained_heap_bytes(record: &RecordValue) -> Option<usize> {
    let mut bytes = record
        .fields
        .capacity()
        .checked_mul(size_of::<RecordField>())?;
    for field in &record.fields {
        bytes = bytes
            .checked_add(field.name.capacity())?
            .checked_add(value_retained_heap_bytes(&field.value)?)?;
    }
    if let Some(meta) = record.metadata.as_deref() {
        bytes = bytes.checked_add(meta.retained_heap_bytes()?)?;
    }
    Some(bytes)
}

fn find_sorted_key<V>(entries: &[(String, V)], key: &str) -> Option<usize> {
    entries
        .binary_search_by(|(name, _)| name.as_str().cmp(key))
        .ok()
}

fn set_sorted_key<V>(entries: &mut Vec<(String, V)>, key: &str, value: V) {
    match entries.binary_search_by(|(name, _)| name.as_str().cmp(key)) {
        Ok(idx) => entries[idx].1 = value,
        Err(idx) => entries.insert(idx, (key.to_string(), value)),
    }
}

fn remove_sorted_key<V>(entries: &mut Vec<(String, V)>, key: &str) {
    if let Some(idx) = find_sorted_key(entries, key) {
        entries.remove(idx);
    }
}

fn rename_sorted_key<V>(entries: &mut Vec<(String, V)>, old_key: &str, new_key: &str) {
    if let Some(old_idx) = find_sorted_key(entries, old_key) {
        let (_, value) = entries.remove(old_idx);
        if find_sorted_key(entries, new_key).is_none() {
            set_sorted_key(entries, new_key, value);
        }
    }
}

fn array_matches_fixed_shape(desc_shape: &[i32], array: &ArrayValue) -> bool {
    if desc_shape.is_empty() || desc_shape.iter().any(|&dim| dim <= 0) {
        return true;
    }
    let actual = if array.shape().is_empty() {
        &[1]
    } else {
        array.shape()
    };
    actual.len() == desc_shape.len()
        && actual
            .iter()
            .zip(desc_shape)
            .all(|(&got, &expected)| got == expected as usize)
}

fn value_retained_heap_bytes(value: &Value) -> Option<usize> {
    match value {
        Value::Scalar(ScalarValue::String(value)) | Value::TableRef(value) => {
            Some(value.capacity())
        }
        Value::Scalar(_) => Some(0),
        Value::Array(value) => array_retained_heap_bytes(value),
        Value::Record(value) => record_retained_heap_bytes(value),
    }
}

fn array_retained_heap_bytes(value: &ArrayValue) -> Option<usize> {
    let dimensions = value.ndim().checked_mul(2 * size_of::<usize>())?;
    let payload = match value {
        ArrayValue::Bool(values) => values.len().checked_mul(size_of::<bool>())?,
        ArrayValue::UInt8(values) => values.len().checked_mul(size_of::<u8>())?,
        ArrayValue::UInt16(values) => values.len().checked_mul(size_of::<u16>())?,
        ArrayValue::UInt32(values) => values.len().checked_mul(size_of::<u32>())?,
        ArrayValue::Int16(values) => values.len().checked_mul(size_of::<i16>())?,
        ArrayValue::Int32(values) => values.len().checked_mul(size_of::<i32>())?,
        ArrayValue::Int64(values) => values.len().checked_mul(size_of::<i64>())?,
        ArrayValue::Float32(values) => values.len().checked_mul(size_of::<f32>())?,
        ArrayValue::Float64(values) => values.len().checked_mul(size_of::<f64>())?,
        ArrayValue::Complex32(values) => values.len().checked_mul(size_of::<Complex32>())?,
        ArrayValue::Complex64(values) => values.len().checked_mul(size_of::<Complex64>())?,
        ArrayValue::String(values) => {
            let inline = values.len().checked_mul(size_of::<String>())?;
            values
                .iter()
                .try_fold(inline, |bytes, value| bytes.checked_add(value.capacity()))?
        }
    };
    payload.checked_add(dimensions)
}

impl From<ScalarValue> for Value {
    /// Wraps a [`ScalarValue`] in the `Value::Scalar` variant.
    fn from(value: ScalarValue) -> Self {
        Self::Scalar(value)
    }
}

impl From<ArrayValue> for Value {
    /// Wraps an [`ArrayValue`] in the `Value::Array` variant.
    fn from(value: ArrayValue) -> Self {
        Self::Array(value)
    }
}

impl From<RecordValue> for Value {
    /// Wraps a [`RecordValue`] in the `Value::Record` variant.
    fn from(value: RecordValue) -> Self {
        Self::Record(value)
    }
}

#[cfg(test)]
mod tests {
    use super::{
        ArrayValue, Complex64, PrimitiveType, RecordField, RecordValue, ScalarValue, TypeTag,
        Value, ValueKind, ValueRank,
    };
    use ndarray::{Array, IxDyn};

    #[test]
    fn scalar_type_tag_is_derived_from_variant() {
        let value = ScalarValue::Float64(3.5);
        let tag = value.type_tag();
        assert_eq!(tag.primitive, PrimitiveType::Float64);
        assert_eq!(tag.rank, ValueRank::Scalar);
    }

    #[test]
    fn array_type_tag_uses_array_rank() {
        let values = vec![1_i16, -2_i16, 3_i16];
        let array = ArrayValue::from_i16_vec(values);
        let tag = array.type_tag();
        assert_eq!(tag.primitive, PrimitiveType::Int16);
        assert_eq!(tag.rank, ValueRank::Array);
        assert_eq!(array.ndim(), 1);
        assert_eq!(array.shape(), &[3]);
    }

    #[test]
    fn unsigned_scalar_and_array_type_tags_are_supported() {
        let scalar = ScalarValue::UInt32(7);
        assert_eq!(scalar.type_tag(), TypeTag::scalar(PrimitiveType::UInt32));

        let array = ArrayValue::from_u8_vec(vec![1, 2, 3]);
        assert_eq!(array.type_tag(), TypeTag::array(PrimitiveType::UInt8));
    }

    #[test]
    fn record_has_no_primitive_type_tag() {
        let record = RecordValue::new(vec![RecordField::new(
            "answer",
            Value::Scalar(ScalarValue::Int32(42)),
        )]);
        assert_eq!(Value::Record(record).type_tag(), None);
    }

    #[test]
    fn value_kind_includes_record() {
        let value = Value::Record(RecordValue::new(vec![]));
        assert_eq!(value.kind(), ValueKind::Record);
    }

    #[test]
    fn table_ref_has_no_primitive_type_tag() {
        let value = Value::table_ref("ANTENNA");
        assert_eq!(value.kind(), ValueKind::TableRef);
        assert_eq!(value.type_tag(), None);
        assert_eq!(value.as_table_ref(), Some("ANTENNA"));
    }

    #[test]
    fn record_lookup_returns_matching_value() {
        let mut record = RecordValue::default();
        record.push(RecordField::new(
            "z",
            Value::Array(ArrayValue::Complex64(
                Array::from_shape_vec(IxDyn(&[1, 1]), vec![Complex64 { re: 1.0, im: -2.0 }])
                    .expect("shape")
                    .into_dyn(),
            )),
        ));

        let value = record.get("z");
        assert_eq!(
            value,
            Some(&Value::Array(ArrayValue::Complex64(
                Array::from_shape_vec(IxDyn(&[1, 1]), vec![Complex64 { re: 1.0, im: -2.0 }],)
                    .expect("shape")
                    .into_dyn(),
            )))
        );
    }

    #[test]
    fn record_remove_returns_value() {
        let mut record = RecordValue::new(vec![
            RecordField::new("a", Value::Scalar(ScalarValue::Int32(1))),
            RecordField::new("b", Value::Scalar(ScalarValue::Int32(2))),
        ]);
        let removed = record.remove("a");
        assert_eq!(removed, Some(Value::Scalar(ScalarValue::Int32(1))));
        assert_eq!(record.len(), 1);
        assert!(record.get("a").is_none());
        assert!(record.get("b").is_some());
    }

    #[test]
    fn record_remove_missing_returns_none() {
        let mut record = RecordValue::new(vec![RecordField::new(
            "a",
            Value::Scalar(ScalarValue::Int32(1)),
        )]);
        assert_eq!(record.remove("z"), None);
        assert_eq!(record.len(), 1);
    }

    #[test]
    fn record_rename_field() {
        let mut record = RecordValue::new(vec![
            RecordField::new("old", Value::Scalar(ScalarValue::Int32(7))),
            RecordField::new("other", Value::Scalar(ScalarValue::Int32(8))),
        ]);
        assert!(record.rename_field("old", "new"));
        assert!(record.get("old").is_none());
        assert_eq!(
            record.get("new"),
            Some(&Value::Scalar(ScalarValue::Int32(7)))
        );
        // Self-rename succeeds; colliding with another existing field is rejected.
        assert!(record.rename_field("new", "new"));
        assert!(!record.rename_field("new", "other"));
        assert_eq!(record.len(), 2);
        assert_eq!(
            record.get("new"),
            Some(&Value::Scalar(ScalarValue::Int32(7)))
        );
        assert_eq!(
            record.get("other"),
            Some(&Value::Scalar(ScalarValue::Int32(8)))
        );
        assert!(!record.rename_field("missing", "x"));
    }

    #[test]
    fn array_from_vec_releases_spare_capacity_for_retained_heap_bytes() {
        let mut buf: Vec<f64> = Vec::with_capacity(1024);
        buf.push(1.0);
        let arr = ArrayValue::from_f64_vec(buf);
        assert_eq!(
            arr.retained_heap_bytes(),
            Some(size_of::<f64>() + 2 * size_of::<usize>())
        );
    }

    #[test]
    fn sort_cmp_integers() {
        use std::cmp::Ordering;
        assert_eq!(
            ScalarValue::Int32(1).sort_cmp(&ScalarValue::Int32(2)),
            Some(Ordering::Less)
        );
        assert_eq!(
            ScalarValue::Int32(5).sort_cmp(&ScalarValue::Int32(5)),
            Some(Ordering::Equal)
        );
        assert_eq!(
            ScalarValue::Int32(9).sort_cmp(&ScalarValue::Int32(3)),
            Some(Ordering::Greater)
        );
        assert_eq!(
            ScalarValue::UInt8(0).sort_cmp(&ScalarValue::UInt8(255)),
            Some(Ordering::Less)
        );
        assert_eq!(
            ScalarValue::Int64(-1).sort_cmp(&ScalarValue::Int64(1)),
            Some(Ordering::Less)
        );
    }

    #[test]
    fn sort_cmp_floats_total_ordering() {
        use std::cmp::Ordering;
        assert_eq!(
            ScalarValue::Float64(1.0).sort_cmp(&ScalarValue::Float64(2.0)),
            Some(Ordering::Less)
        );
        // NaN sorts after all other values with total_cmp.
        assert_eq!(
            ScalarValue::Float64(f64::NAN).sort_cmp(&ScalarValue::Float64(f64::INFINITY)),
            Some(Ordering::Greater)
        );
        // -0.0 < +0.0 with total_cmp.
        assert_eq!(
            ScalarValue::Float64(-0.0).sort_cmp(&ScalarValue::Float64(0.0)),
            Some(Ordering::Less)
        );
        // Float32 works too.
        assert_eq!(
            ScalarValue::Float32(f32::NAN).sort_cmp(&ScalarValue::Float32(1.0)),
            Some(Ordering::Greater)
        );
    }

    #[test]
    fn sort_cmp_strings() {
        use std::cmp::Ordering;
        assert_eq!(
            ScalarValue::String("alpha".into()).sort_cmp(&ScalarValue::String("beta".into())),
            Some(Ordering::Less)
        );
        assert_eq!(
            ScalarValue::String("z".into()).sort_cmp(&ScalarValue::String("a".into())),
            Some(Ordering::Greater)
        );
    }

    #[test]
    fn sort_cmp_booleans() {
        use std::cmp::Ordering;
        assert_eq!(
            ScalarValue::Bool(false).sort_cmp(&ScalarValue::Bool(true)),
            Some(Ordering::Less)
        );
        assert_eq!(
            ScalarValue::Bool(true).sort_cmp(&ScalarValue::Bool(true)),
            Some(Ordering::Equal)
        );
    }

    #[test]
    fn sort_cmp_complex_returns_none() {
        use super::Complex32;
        assert_eq!(
            ScalarValue::Complex32(Complex32 { re: 1.0, im: 0.0 })
                .sort_cmp(&ScalarValue::Complex32(Complex32 { re: 2.0, im: 0.0 })),
            None
        );
        assert_eq!(
            ScalarValue::Complex64(Complex64 { re: 1.0, im: 0.0 })
                .sort_cmp(&ScalarValue::Complex64(Complex64 { re: 2.0, im: 0.0 })),
            None
        );
    }

    #[test]
    fn sort_cmp_type_mismatch_returns_none() {
        assert_eq!(
            ScalarValue::Int32(1).sort_cmp(&ScalarValue::Float64(1.0)),
            None
        );
        assert_eq!(
            ScalarValue::String("a".into()).sort_cmp(&ScalarValue::Int32(1)),
            None
        );
    }
}

#[cfg(test)]
#[path = "value_tests.rs"]
mod metadata_tests;
