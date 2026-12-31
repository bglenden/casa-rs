// SPDX-License-Identifier: LGPL-3.0-or-later
use std::collections::HashMap;

use crate::storage::{data_type::CasacoreDataType, stman_array_file::make_empty_array};
use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use thiserror::Error;

/// Errors produced during schema construction or column option validation.
///
/// These are returned by [`TableSchema::new`] and [`ColumnSchema::with_options`]
/// when the supplied configuration violates a schema invariant. They correspond
/// to the exceptions that C++ `TableDesc::addColumn` and `ColumnDesc` constructors
/// would throw at runtime.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum SchemaError {
    /// A column name appears more than once in the schema.
    ///
    /// Cf. C++ `TableDesc::addColumn`, which throws `TableError` on duplicates.
    #[error("schema contains duplicate column name \"{0}\"")]
    DuplicateColumn(String),

    /// The `direct` option was set on a column that is neither scalar nor a
    /// [`ArrayShapeContract::Fixed`] array.
    ///
    /// Direct storage requires the cell size to be constant across all rows.
    /// Scalar columns and fixed-shape arrays satisfy that requirement; record
    /// columns and variable-shape arrays do not.
    ///
    /// CASA calibration tables use direct scalar columns such as `TIME`, so the
    /// Rust schema must accept the same column-flag combination.
    #[error("column \"{0}\" uses Direct but is not FixedShape array")]
    DirectRequiresFixedShape(String),

    /// A column with the given name does not exist in the schema.
    ///
    /// Returned by [`TableSchema::remove_column`] and [`TableSchema::rename_column`]
    /// when the specified column is not found.
    #[error("column \"{0}\" not found in schema")]
    ColumnNotFound(String),
}

/// Storage and behaviour flags for a single column.
///
/// These correspond to the bit flags carried by C++ `ColumnDesc` (specifically
/// `ColumnDesc::Direct` and `ColumnDesc::Undefined`). Both default to `false`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct ColumnOptions {
    /// Store cell data inline (directly) within the table file rather than
    /// in a separate storage manager file.
    ///
    /// Only valid for scalar columns and [`ArrayShapeContract::Fixed`] array
    /// columns; setting this on any other kind of column returns
    /// [`SchemaError::DirectRequiresFixedShape`].
    /// Cf. C++ `ColumnDesc::Direct`.
    pub direct: bool,

    /// Allow cells in this column to be left in an undefined (empty) state.
    ///
    /// casacore gives the flag a meaning only for scalar columns: a scalar
    /// cell equal to the column's default value reads as undefined. A
    /// missing scalar with a custom default is initialized to that value.
    /// Casacore accepts the flag on every column of a standard data type, arrays and
    /// records included (`BaseColumnDesc`'s constructor refuses it only for
    /// `TpOther`), and CASA uses it that way: a `ComponentList` declares its
    /// variable-shape `Optional_Parameters` column `Undefined`. The flag is
    /// therefore accepted on every column type and persisted as written. It
    /// leaves record cells defined, as casacore's
    /// `ScalarRecordColumnData::isDefined` does: a record never written reads
    /// as an empty one.
    /// Cf. C++ `ColumnDesc::Undefined`.
    pub undefined: bool,
}

/// Describes the shape contract of an array column.
///
/// This type is the payload of [`ColumnType::Array`] and distinguishes between
/// columns where every row has the same shape and those where the shape may vary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ArrayShapeContract {
    /// Every row stores an array with exactly this shape.
    ///
    /// Corresponds to `ArrayColumnDesc<T>` constructed with a fixed `IPosition`
    /// and the `ColumnDesc::Direct` flag in C++. The shape is recorded in the
    /// schema and enforced on every write.
    Fixed {
        /// Required array extents in logical axis order.
        shape: Vec<usize>,
    },

    /// Each row may store an array with a different shape.
    ///
    /// Corresponds to C++ indirect array columns (`ArrayColumnDesc<T>` without a
    /// fixed shape). `ndim`, when `Some`, constrains the number of dimensions but
    /// not the extent along each axis; when `None` the dimensionality is also
    /// unconstrained.
    Variable {
        /// Required rank when known, or None to allow varying ranks.
        ndim: Option<usize>,
    },
}

/// The kind of data a column holds.
///
/// Every [`ColumnSchema`] carries one of these three variants, mirroring the
/// three column categories recognised by C++ casacore: scalar (`ScalarColumnDesc`),
/// array (`ArrayColumnDesc`), and record (`RecordColumnDesc` / `TpRecord`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ColumnType {
    /// A single primitive value per row.
    Scalar,

    /// A multi-dimensional array per row, with the given [`ArrayShapeContract`].
    Array(ArrayShapeContract),

    /// A nested keyword/value record per row.
    ///
    /// Record columns carry no numeric [`PrimitiveType`]; their data type is
    /// implicitly `TpRecord` in C++ terms.
    Record,
}

/// The usual typed zero needs no allocation. Preserve all other defaults,
/// including negative zero, through schema copies.
#[derive(Debug, Clone, Default)]
pub(crate) struct ScalarDefault(Option<Box<ScalarValue>>);

impl ScalarDefault {
    pub(crate) fn new(value: ScalarValue) -> Self {
        if same_default(&value, &zero(value.primitive_type())) {
            Self::default()
        } else {
            Self(Some(Box::new(value)))
        }
    }

    pub(crate) fn explicit(&self) -> Option<&ScalarValue> {
        self.0.as_deref()
    }

    // Only the exact implicit zero can be reconstructed from an absent
    // field. A stored negative zero must keep its sign even though the
    // numeric comparison in isDefined treats both zeros alike.
    pub(crate) fn can_omit(&self, value: &ScalarValue) -> bool {
        self.0.is_none() && same_default(value, &zero(value.primitive_type()))
    }

    fn matches(&self, value: &ScalarValue) -> bool {
        match self.explicit() {
            Some(default) => value == default,
            None => *value == zero(value.primitive_type()),
        }
    }

    pub(crate) fn value(&self, ty: PrimitiveType) -> ScalarValue {
        self.explicit().cloned().unwrap_or_else(|| zero(ty))
    }

    pub(crate) fn retained_heap_bytes(&self) -> Option<usize> {
        match self.explicit() {
            None => Some(0),
            Some(ScalarValue::String(s)) => size_of::<ScalarValue>().checked_add(s.capacity()),
            Some(_) => Some(size_of::<ScalarValue>()),
        }
    }
}

// Schema identity must be reflexive even for NaN and preserve the sign
// of zero. Cell definedness instead uses ordinary scalar equality.
fn same_default(a: &ScalarValue, b: &ScalarValue) -> bool {
    use ScalarValue::*;
    match (a, b) {
        (Float32(a), Float32(b)) => a.to_bits() == b.to_bits(),
        (Float64(a), Float64(b)) => a.to_bits() == b.to_bits(),
        (Complex32(a), Complex32(b)) => {
            a.re.to_bits() == b.re.to_bits() && a.im.to_bits() == b.im.to_bits()
        }
        (Complex64(a), Complex64(b)) => {
            a.re.to_bits() == b.re.to_bits() && a.im.to_bits() == b.im.to_bits()
        }
        _ => a == b,
    }
}

impl PartialEq for ScalarDefault {
    fn eq(&self, other: &Self) -> bool {
        match (self.explicit(), other.explicit()) {
            (Some(a), Some(b)) => same_default(a, b),
            (None, None) => true,
            _ => false,
        }
    }
}
impl Eq for ScalarDefault {}

/// Describes a single column within a [`TableSchema`].
///
/// Corresponds to C++ `ColumnDesc`. A `ColumnSchema` captures the column name,
/// its [`ColumnType`] (scalar, array, or record), the primitive [`PrimitiveType`]
/// of the stored elements (absent for record columns), and any additional
/// [`ColumnOptions`] flags.
///
/// Use the factory methods [`ColumnSchema::scalar`], [`ColumnSchema::record`],
/// [`ColumnSchema::array_fixed`], and [`ColumnSchema::array_variable`] to
/// construct instances, then optionally call [`ColumnSchema::with_options`] to
/// attach non-default flags.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnSchema {
    name: String,
    column_type: ColumnType,
    data_type: Option<PrimitiveType>,
    options: ColumnOptions,
    comment: String,
    max_length: u32,
    pub(crate) scalar_default: ScalarDefault,
}

impl ColumnSchema {
    /// Create a scalar column holding one primitive value per row.
    ///
    /// Corresponds to C++ `ScalarColumnDesc<T>`. The column has no shape
    /// constraint and no special storage flags by default.
    pub fn scalar(name: impl Into<String>, data_type: PrimitiveType) -> Self {
        Self {
            name: name.into(),
            column_type: ColumnType::Scalar,
            data_type: Some(data_type),
            options: ColumnOptions::default(),
            comment: String::new(),
            max_length: 0,
            scalar_default: ScalarDefault::default(),
        }
    }

    /// Create a record column holding a nested keyword/value record per row.
    ///
    /// Corresponds to a C++ column with data type `TpRecord`. Record columns
    /// carry no numeric element type, so [`ColumnSchema::data_type`] returns
    /// `None` for these columns.
    pub fn record(name: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            column_type: ColumnType::Record,
            data_type: None,
            options: ColumnOptions::default(),
            comment: String::new(),
            max_length: 0,
            scalar_default: ScalarDefault::default(),
        }
    }

    /// Create an array column with a fixed shape shared by every row.
    ///
    /// Corresponds to C++ `ArrayColumnDesc<T>` constructed with a fixed
    /// `IPosition`. The supplied `shape` is embedded in the schema and every
    /// cell must conform to it. This column kind is eligible for direct storage
    /// via [`ColumnOptions::direct`].
    pub fn array_fixed(
        name: impl Into<String>,
        data_type: PrimitiveType,
        shape: Vec<usize>,
    ) -> Self {
        Self {
            name: name.into(),
            column_type: ColumnType::Array(ArrayShapeContract::Fixed { shape }),
            data_type: Some(data_type),
            options: ColumnOptions::default(),
            comment: String::new(),
            max_length: 0,
            scalar_default: ScalarDefault::default(),
        }
    }

    /// Create an array column whose shape may differ between rows.
    ///
    /// Corresponds to C++ `ArrayColumnDesc<T>` without a fixed shape (indirect
    /// array). `ndim` optionally constrains the number of dimensions; pass
    /// `None` to leave both dimensionality and extents unconstrained.
    pub fn array_variable(
        name: impl Into<String>,
        data_type: PrimitiveType,
        ndim: Option<usize>,
    ) -> Self {
        Self {
            name: name.into(),
            column_type: ColumnType::Array(ArrayShapeContract::Variable { ndim }),
            data_type: Some(data_type),
            options: ColumnOptions::default(),
            comment: String::new(),
            max_length: 0,
            scalar_default: ScalarDefault::default(),
        }
    }

    /// Attach additional storage/behaviour options to this column.
    ///
    /// Validates the combination of options against the column kind and returns
    /// [`SchemaError::DirectRequiresFixedShape`] if the options are incompatible.
    /// On success returns `self` with the options applied, enabling builder-style
    /// construction.
    pub fn with_options(mut self, options: ColumnOptions) -> Result<Self, SchemaError> {
        self.options = options;
        self.validate_options()?;
        Ok(self)
    }

    /// Attach the column description comment persisted in `table.dat`.
    ///
    /// This corresponds to the optional comment argument on casacore
    /// `ColumnDesc`/`ScalarColumnDesc` constructors.
    pub fn with_comment(mut self, comment: impl Into<String>) -> Self {
        self.comment = comment.into();
        self
    }

    /// Attach the persisted maximum string length for string columns.
    ///
    /// Casacore uses zero for variable-length strings. Non-string columns
    /// ignore this value on the data path, but it is preserved in the column
    /// descriptor for compatibility.
    pub fn with_max_length(mut self, max_length: u32) -> Self {
        self.max_length = max_length;
        self
    }

    /// Return the column name.
    pub fn name(&self) -> &str {
        &self.name
    }

    pub(crate) fn renamed(mut self, name: String) -> Self {
        self.name = name;
        self
    }

    /// Return the column kind (scalar, array, or record).
    pub fn column_type(&self) -> &ColumnType {
        &self.column_type
    }

    /// Return the primitive element type, or `None` for record columns.
    pub fn data_type(&self) -> Option<PrimitiveType> {
        self.data_type
    }

    pub(crate) fn scalar_is_defined(&self, value: &ScalarValue) -> bool {
        !self.options.undefined || !self.scalar_default.matches(value)
    }

    /// Initial cell contents for a new row. Scalars use the descriptor's
    /// default, normally zero, `false`, or an empty string. Fixed arrays are
    /// zero-filled. Records and variable arrays have no initial value.
    pub fn initial_value(&self) -> Option<Value> {
        let ty = self.data_type()?;
        match self.column_type() {
            ColumnType::Scalar => Some(Value::Scalar(self.scalar_default.value(ty))),
            ColumnType::Array(ArrayShapeContract::Fixed { shape }) => Some(make_empty_array(
                CasacoreDataType::from_primitive_type(ty, false),
                shape,
            )),
            ColumnType::Array(ArrayShapeContract::Variable { .. }) | ColumnType::Record => None,
        }
    }

    /// Return the storage and behaviour flags for this column.
    pub fn options(&self) -> ColumnOptions {
        self.options
    }

    /// Return the column description comment persisted in `table.dat`.
    pub fn comment(&self) -> &str {
        &self.comment
    }

    /// Return the persisted maximum string length from the column descriptor.
    pub fn max_length(&self) -> u32 {
        self.max_length
    }

    pub(crate) fn retained_heap_bytes(&self) -> Option<usize> {
        let shape_bytes = match &self.column_type {
            ColumnType::Array(ArrayShapeContract::Fixed { shape }) => {
                shape.capacity().checked_mul(size_of::<usize>())?
            }
            ColumnType::Scalar
            | ColumnType::Record
            | ColumnType::Array(ArrayShapeContract::Variable { .. }) => 0,
        };
        self.name
            .capacity()
            .checked_add(self.comment.capacity())?
            .checked_add(self.scalar_default.retained_heap_bytes()?)?
            .checked_add(shape_bytes)
    }

    fn validate_options(&self) -> Result<(), SchemaError> {
        if self.options.direct
            && !matches!(
                self.column_type,
                ColumnType::Scalar | ColumnType::Array(ArrayShapeContract::Fixed { .. })
            )
        {
            return Err(SchemaError::DirectRequiresFixedShape(self.name.clone()));
        }
        Ok(())
    }
}

/// Defines the structure of a casacore table: an ordered set of column descriptions.
///
/// Corresponds to C++ `TableDesc`. A `TableSchema` is constructed before the
/// table itself and subsequently embedded in the on-disk table directory. It
/// records all column names, types, shapes, and storage flags that govern how
/// data is stored and retrieved.
///
/// From the C++ docs: "A table description consists of: name, version, comment,
/// a set of column descriptions, and a keyword set." This Rust type covers the
/// name, version and comment (its [`TableDescHeader`]) and the column
/// descriptions; keywords are handled separately.
///
/// # Example
///
/// ```rust
/// use casa_tables::{ColumnSchema, TableSchema};
/// use casa_core::PrimitiveType;
///
/// let schema = TableSchema::new(vec![
///     ColumnSchema::scalar("time", PrimitiveType::Float64),
///     ColumnSchema::array_fixed("data", PrimitiveType::Float32, vec![4, 64]),
/// ])
/// .expect("no duplicate columns");
/// ```
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TableSchema {
    columns: Vec<ColumnSchema>,
    column_lookup: HashMap<String, usize>,
    header: TableDescHeader,
}

/// The name, version and comment heading a casacore table description.
///
/// C++ `TableDesc` carries them in front of its column descriptions, and
/// `table.dat` stores them for every table. Producers name their
/// descriptions: CASA's component lists are `ComponentListDescription`,
/// version `4`, with the comment "A description of a component list".
/// casacore does not interpret them when it opens a table; they are kept so
/// that a table re-saved by casa-rs describes itself as casacore wrote it.
/// All three are empty for a schema built in Rust until
/// [`TableSchema::with_header`] sets them.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct TableDescHeader {
    /// The description's name, C++ `TableDesc::getType()`.
    pub name: String,
    /// The description's version string, C++ `TableDesc::version()`.
    pub version: String,
    /// The description's comment, C++ `TableDesc::comment()`.
    pub comment: String,
}

impl TableSchema {
    /// Collect [`ColumnSchema::initial_value`] cells in schema order.
    pub fn default_row(&self) -> RecordValue {
        RecordValue::new(
            self.columns()
                .iter()
                .filter_map(|col| Some(RecordField::new(col.name(), col.initial_value()?)))
                .collect(),
        )
    }

    /// Return this schema with its table-description header replaced.
    ///
    /// Cf. the C++ `TableDesc(name, version, option)` constructor and
    /// `TableDesc::comment()`.
    pub fn with_header(mut self, header: TableDescHeader) -> Self {
        self.header = header;
        self
    }

    /// The table description's name, version and comment.
    ///
    /// A table opened from disk reports what its `table.dat` holds; a schema
    /// built in Rust reports empty strings unless [`Self::with_header`] set
    /// them.
    pub fn header(&self) -> &TableDescHeader {
        &self.header
    }

    /// Construct a `TableSchema` from an ordered list of column descriptions.
    ///
    /// Validates each [`ColumnSchema`]'s options (see [`ColumnSchema::with_options`])
    /// and rejects the schema if any two columns share the same name, returning
    /// [`SchemaError::DuplicateColumn`]. Cf. C++ `TableDesc::addColumn`, which
    /// throws `TableError` on the first duplicate encountered.
    pub fn new(columns: Vec<ColumnSchema>) -> Result<Self, SchemaError> {
        let mut column_lookup = HashMap::with_capacity(columns.len());
        for (index, column) in columns.iter().enumerate() {
            column.validate_options()?;
            if column_lookup.contains_key(&column.name) {
                return Err(SchemaError::DuplicateColumn(column.name.clone()));
            }
            column_lookup.insert(column.name.clone(), index);
        }
        Ok(Self {
            columns,
            column_lookup,
            header: TableDescHeader::default(),
        })
    }

    /// Return the ordered slice of column descriptions.
    ///
    /// The order matches the order supplied to [`TableSchema::new`].
    /// Cf. C++ `TableDesc::columnDescSet()`.
    pub fn columns(&self) -> &[ColumnSchema] {
        &self.columns
    }

    /// Look up a column description by name.
    ///
    /// Returns `None` if no column with the given name exists.
    /// Cf. C++ `TableDesc::columnDesc(name)`, which throws on a missing column.
    pub fn column(&self, name: &str) -> Option<&ColumnSchema> {
        self.column_index(name)
            .and_then(|index| self.columns.get(index))
    }

    pub(crate) fn column_index(&self, name: &str) -> Option<usize> {
        self.column_lookup.get(name).copied()
    }

    /// Return `true` if a column with the given name exists in this schema.
    ///
    /// Cf. C++ `TableDesc::isColumn(name)`.
    pub fn contains_column(&self, name: &str) -> bool {
        self.column_lookup.contains_key(name)
    }

    /// Check member column names and element types, then widen any fixed
    /// arrays the member cannot provide with the first table's shape.
    pub(crate) fn merge_concatenation(&mut self, member: &Self) -> bool {
        if self.columns == member.columns {
            return true;
        }
        if self.columns.len() != member.columns.len()
            || !self.columns.iter().all(|column| {
                member.column(column.name()).is_some_and(|other| {
                    column.data_type == other.data_type
                        && std::mem::discriminant(&column.column_type)
                            == std::mem::discriminant(&other.column_type)
                })
            })
        {
            return false;
        }
        // casacore checks types by name, then checks fixed shapes in each
        // member's descriptor order. A change clears both rank and options.
        for (column, other) in self.columns.iter_mut().zip(&member.columns) {
            if matches!(
                column.column_type,
                ColumnType::Array(ArrayShapeContract::Fixed { .. })
            ) && column.column_type != other.column_type
            {
                column.column_type = ColumnType::Array(ArrayShapeContract::Variable { ndim: None });
                column.options = ColumnOptions::default();
            } else if let ColumnType::Array(ArrayShapeContract::Variable {
                ndim: Some(expected),
            }) = column.column_type
                && let Some(other_by_name) = member.column(column.name())
            {
                let other_ndim = match &other_by_name.column_type {
                    ColumnType::Array(ArrayShapeContract::Variable { ndim }) => *ndim,
                    ColumnType::Array(ArrayShapeContract::Fixed { shape }) => Some(shape.len()),
                    _ => None,
                };
                if other_ndim != Some(expected) {
                    column.column_type =
                        ColumnType::Array(ArrayShapeContract::Variable { ndim: None });
                }
            }
        }
        true
    }

    pub(crate) fn widen_fixed_arrays(&mut self, names: &[&str]) -> Vec<String> {
        let mut changed = Vec::new();
        for &name in names {
            let Some(&index) = self.column_lookup.get(name) else {
                continue;
            };
            let column = &mut self.columns[index];
            if let ColumnType::Array(ArrayShapeContract::Fixed { shape }) = &column.column_type {
                column.column_type = ColumnType::Array(ArrayShapeContract::Variable {
                    ndim: Some(shape.len()),
                });
                column.options.direct = false;
                changed.push(name.to_string());
            }
        }
        changed
    }

    pub(crate) fn retained_heap_bytes(&self) -> Option<usize> {
        let mut bytes = self
            .columns
            .capacity()
            .checked_mul(size_of::<ColumnSchema>())?
            .checked_add(
                self.column_lookup
                    .capacity()
                    .checked_mul(size_of::<(String, usize)>())?,
            )?;
        for column in &self.columns {
            bytes = bytes.checked_add(column.retained_heap_bytes()?)?;
        }
        for name in self.column_lookup.keys() {
            bytes = bytes.checked_add(name.capacity())?;
        }
        bytes
            .checked_add(self.header.name.capacity())?
            .checked_add(self.header.version.capacity())?
            .checked_add(self.header.comment.capacity())
    }

    /// Add a column to the schema.
    ///
    /// Returns [`SchemaError::DuplicateColumn`] if a column with the same
    /// name already exists. Validates the column's options before inserting.
    /// Cf. C++ `TableDesc::addColumn`.
    pub fn add_column(&mut self, col: ColumnSchema) -> Result<(), SchemaError> {
        if self.contains_column(col.name()) {
            return Err(SchemaError::DuplicateColumn(col.name().to_string()));
        }
        col.validate_options()?;
        self.column_lookup
            .insert(col.name().to_string(), self.columns.len());
        self.columns.push(col);
        Ok(())
    }

    /// Remove a column by name, returning the removed [`ColumnSchema`].
    ///
    /// Returns [`SchemaError::ColumnNotFound`] if no column with the given
    /// name exists. Cf. C++ `TableDesc::removeColumn`.
    pub fn remove_column(&mut self, name: &str) -> Result<ColumnSchema, SchemaError> {
        let pos = self
            .column_index(name)
            .ok_or_else(|| SchemaError::ColumnNotFound(name.to_string()))?;
        let removed = self.columns.remove(pos);
        self.rebuild_lookup();
        Ok(removed)
    }

    /// Rename a column.
    ///
    /// Returns [`SchemaError::ColumnNotFound`] if `old` does not exist, or
    /// [`SchemaError::DuplicateColumn`] if `new` already exists.
    /// Cf. C++ `TableDesc::renameColumn`.
    pub fn rename_column(&mut self, old: &str, new: &str) -> Result<(), SchemaError> {
        let idx = self
            .column_index(old)
            .ok_or_else(|| SchemaError::ColumnNotFound(old.to_string()))?;
        if self.contains_column(new) {
            return Err(SchemaError::DuplicateColumn(new.to_string()));
        }
        let new_name = new.to_string();
        self.column_lookup.remove(old);
        self.columns[idx].name = new_name.clone();
        self.column_lookup.insert(new_name, idx);
        Ok(())
    }

    fn rebuild_lookup(&mut self) {
        self.column_lookup.clear();
        self.column_lookup.extend(
            self.columns
                .iter()
                .enumerate()
                .map(|(index, column)| (column.name.clone(), index)),
        );
    }
}

fn zero(ty: PrimitiveType) -> ScalarValue {
    use PrimitiveType::*;
    match ty {
        Bool => ScalarValue::Bool(false),
        UInt8 => ScalarValue::UInt8(0),
        UInt16 => ScalarValue::UInt16(0),
        UInt32 => ScalarValue::UInt32(0),
        Int16 => ScalarValue::Int16(0),
        Int32 => ScalarValue::Int32(0),
        Int64 => ScalarValue::Int64(0),
        Float32 => ScalarValue::Float32(0.0),
        Float64 => ScalarValue::Float64(0.0),
        Complex32 => ScalarValue::Complex32(Default::default()),
        Complex64 => ScalarValue::Complex64(Default::default()),
        String => ScalarValue::String(Default::default()),
    }
}

#[cfg(test)]
mod tests {
    use casa_core::{
        ArrayD, ArrayValue, Complex32, Complex64, PrimitiveType, RecordField, ScalarValue,
    };

    use super::{ColumnOptions, ColumnSchema, SchemaError, TableSchema};

    #[test]
    fn default_identity_preserves_float_bits_while_cells_use_numeric_equality() {
        use super::ScalarDefault;
        let nan = ScalarDefault::new(ScalarValue::Float64(f64::NAN));
        assert_eq!(nan, nan.clone());
        assert!(!nan.matches(&ScalarValue::Float64(f64::NAN)));
        let negative = ScalarDefault::new(ScalarValue::Float32(-0.0));
        assert_ne!(negative, ScalarDefault::default());
        assert!(negative.matches(&ScalarValue::Float32(0.0)));
        let complex = ScalarDefault::new(ScalarValue::Complex64(Complex64::new(-0.0, f64::NAN)));
        assert_eq!(complex, complex.clone());
        assert_ne!(
            complex,
            ScalarDefault::new(ScalarValue::Complex64(Complex64::new(0.0, f64::NAN)))
        );
        let text = String::from("unavailable");
        let bytes = size_of::<ScalarValue>() + text.capacity();
        let default = ScalarDefault::new(ScalarValue::String(text));
        assert_eq!(default.retained_heap_bytes(), Some(bytes));
        assert_eq!(ScalarDefault::default().retained_heap_bytes(), Some(0));
    }

    #[test]
    fn default_row_keeps_only_initialized_cells_in_schema_order() {
        macro_rules! check {
            ($kind:ident, $zero:expr) => {{
                let ty = PrimitiveType::$kind;
                let schema = TableSchema::new(vec![
                    ColumnSchema::scalar("s", ty),
                    ColumnSchema::array_variable("v", ty, Some(2)),
                    ColumnSchema::record("r"),
                    ColumnSchema::array_fixed("a", ty, vec![2, 3]),
                ])
                .unwrap();
                let array = ArrayValue::$kind(ArrayD::from_elem(vec![2, 3], $zero));
                assert_eq!(
                    schema.default_row().fields(),
                    [
                        RecordField::new("s", ScalarValue::$kind($zero).into()),
                        RecordField::new("a", array.into()),
                    ]
                );
            }};
        }
        check!(Bool, false);
        check!(UInt8, 0);
        check!(UInt16, 0);
        check!(UInt32, 0);
        check!(Int16, 0);
        check!(Int32, 0);
        check!(Int64, 0);
        check!(Float32, 0.0);
        check!(Float64, 0.0);
        check!(Complex32, Complex32::new(0.0, 0.0));
        check!(Complex64, Complex64::new(0.0, 0.0));
        check!(String, String::new());
    }

    #[test]
    fn schema_rejects_duplicate_columns() {
        let schema = TableSchema::new(vec![
            ColumnSchema::scalar("id", PrimitiveType::Int32),
            ColumnSchema::scalar("id", PrimitiveType::Int32),
        ]);
        assert_eq!(schema, Err(SchemaError::DuplicateColumn("id".to_string())));
    }

    #[test]
    fn direct_requires_fixed_array_shape() {
        let column = ColumnSchema::array_variable("data", PrimitiveType::Float32, Some(2))
            .with_options(ColumnOptions {
                direct: true,
                undefined: false,
            });
        assert_eq!(
            column,
            Err(SchemaError::DirectRequiresFixedShape("data".to_string()))
        );
    }

    #[test]
    fn direct_is_allowed_for_scalar_columns() {
        let column =
            ColumnSchema::scalar("time", PrimitiveType::Float64).with_options(ColumnOptions {
                direct: true,
                undefined: false,
            });
        assert!(column.is_ok());
    }

    #[test]
    fn column_comment_and_max_length_are_attached() {
        let column = ColumnSchema::scalar("PRIORITY", PrimitiveType::String)
            .with_comment("CASA priority string")
            .with_max_length(9);
        assert_eq!(column.comment(), "CASA priority string");
        assert_eq!(column.max_length(), 9);
    }

    #[test]
    fn undefined_is_accepted_on_every_column_kind_as_casacore_accepts_it() {
        // casacore refuses `Undefined` only for `TpOther` columns
        // (BaseColDesc.cc), and CASA's ComponentList declares a
        // variable-shape Double array with it (`Optional_Parameters`).
        let undefined = ColumnOptions {
            direct: false,
            undefined: true,
        };
        for column in [
            ColumnSchema::scalar("flag", PrimitiveType::Int32),
            ColumnSchema::array_variable("Optional_Parameters", PrimitiveType::Float64, Some(1)),
            ColumnSchema::array_fixed("fixed", PrimitiveType::Float64, vec![2]),
            ColumnSchema::record("meta"),
        ] {
            let name = column.name().to_string();
            let column = column
                .with_options(undefined)
                .unwrap_or_else(|error| panic!("{name}: {error}"));
            assert!(column.options().undefined, "{name}");
        }
    }

    #[test]
    fn add_column_to_existing_schema() {
        let mut schema = TableSchema::new(vec![ColumnSchema::scalar("a", PrimitiveType::Int32)])
            .expect("valid schema");
        schema
            .add_column(ColumnSchema::scalar("b", PrimitiveType::Float64))
            .expect("add succeeds");
        assert_eq!(schema.columns().len(), 2);
        assert!(schema.contains_column("b"));
    }

    #[test]
    fn add_column_rejects_duplicate() {
        let mut schema = TableSchema::new(vec![ColumnSchema::scalar("a", PrimitiveType::Int32)])
            .expect("valid schema");
        let result = schema.add_column(ColumnSchema::scalar("a", PrimitiveType::Float64));
        assert_eq!(result, Err(SchemaError::DuplicateColumn("a".to_string())));
    }

    #[test]
    fn remove_column_from_schema() {
        let mut schema = TableSchema::new(vec![
            ColumnSchema::scalar("a", PrimitiveType::Int32),
            ColumnSchema::scalar("b", PrimitiveType::Float64),
        ])
        .expect("valid schema");
        let removed = schema.remove_column("a").expect("remove succeeds");
        assert_eq!(removed.name(), "a");
        assert_eq!(schema.columns().len(), 1);
        assert!(!schema.contains_column("a"));
    }

    #[test]
    fn remove_column_missing_errors() {
        let mut schema = TableSchema::new(vec![ColumnSchema::scalar("a", PrimitiveType::Int32)])
            .expect("valid schema");
        let result = schema.remove_column("z");
        assert_eq!(result, Err(SchemaError::ColumnNotFound("z".to_string())));
    }

    #[test]
    fn rename_column_in_schema() {
        let mut schema = TableSchema::new(vec![ColumnSchema::scalar("old", PrimitiveType::Int32)])
            .expect("valid schema");
        schema.rename_column("old", "new").expect("rename succeeds");
        assert!(!schema.contains_column("old"));
        assert!(schema.contains_column("new"));
    }

    #[test]
    fn rename_column_to_existing_name_errors() {
        let mut schema = TableSchema::new(vec![
            ColumnSchema::scalar("a", PrimitiveType::Int32),
            ColumnSchema::scalar("b", PrimitiveType::Float64),
        ])
        .expect("valid schema");
        let result = schema.rename_column("a", "b");
        assert_eq!(result, Err(SchemaError::DuplicateColumn("b".to_string())));
        assert_eq!(
            schema.rename_column("a", "a"),
            Err(SchemaError::DuplicateColumn("a".to_string()))
        );
        // Missing old column must report ColumnNotFound even when new already exists.
        assert_eq!(
            schema.rename_column("missing", "b"),
            Err(SchemaError::ColumnNotFound("missing".to_string()))
        );
    }
}
