// SPDX-License-Identifier: LGPL-3.0-or-later
//! BitFlagsEngine — virtual Bool columns derived from integer bit-flag columns.
//!
//! Maps stored integer columns (UInt8, Int16, Int32) to Bool arrays by applying
//! a configurable bitmask: `virtual_bool[i] = (stored_int[i] & read_mask) != 0`.
//!
//! Nearly every MeasurementSet uses this engine for FLAG columns, where the
//! underlying FLAG_ROW or BIT_FLAGS column stores per-correlation bit flags
//! and the FLAG column presents a boolean view for downstream processing.
//!
//! # On-disk keywords (on the virtual Bool column)
//!
//! - `_BitFlagsEngine_ReadMask` (UInt32) — bitmask for read direction
//! - `_BitFlagsEngine_WriteMask` (UInt32) — bitmask for write direction
//! - `_BitFlagsEngine_ReadMaskKeys` (String array) — symbolic mask names
//! - `_BitFlagsEngine_WriteMaskKeys` (String array) — symbolic mask names
//! - `_BaseMappedArrayEngine_Name` (String) — stored column name
//!
//! # DM type strings
//!
//! `"BitFlagsEngine<uChar   "`, `"BitFlagsEngine<Short   "`, `"BitFlagsEngine<Int     "`
//! (note: no closing `>` — this is a C++ quirk).
//!
//! # C++ equivalent
//!
//! `BitFlagsEngine<uChar|Short|Int>` in
//! `casacore/tables/DataMan/BitFlagsEngine.h`.

use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
use ndarray::ArrayD;

use super::StorageError;
use super::table_control::PlainColumnEntry;
use super::virtual_engine::{VirtualColumnEngine, VirtualContext};

// -- Keyword name constants --------------------------------------------------

/// Keyword storing the name of the underlying integer column.
const KW_STORED_COL: &str = "_BaseMappedArrayEngine_Name";

/// Keyword storing the read-direction bitmask (UInt32).
const KW_READ_MASK: &str = "_BitFlagsEngine_ReadMask";

/// casacore uses the full eight-byte padded valDataTypeId in className().
pub(super) fn manager_type(
    schema: &crate::TableSchema,
    name: &str,
    stored: &str,
) -> Option<&'static str> {
    use casa_core::PrimitiveType;
    let view = schema.column(name)?;
    if !matches!(view.column_type(), crate::ColumnType::Array(_))
        || view.data_type() != Some(PrimitiveType::Bool)
    {
        return None;
    }
    let col = schema.column(stored)?;
    if !matches!(col.column_type(), crate::ColumnType::Array(_)) {
        return None;
    }
    match col.data_type()? {
        PrimitiveType::UInt8 => Some("BitFlagsEngine<uChar   "),
        PrimitiveType::Int16 => Some("BitFlagsEngine<Short   "),
        PrimitiveType::Int32 => Some("BitFlagsEngine<Int     "),
        _ => None,
    }
}

pub(super) fn stored_column(kw: &RecordValue, column: &str) -> Result<String, StorageError> {
    // Older casa-rs tables used this spelling instead of casacore's keyword.
    let key = if kw.get(KW_STORED_COL).is_none()
        && kw.get("_BaseMappedArrayEngine_StoredColumnName").is_some()
    {
        "_BaseMappedArrayEngine_StoredColumnName"
    } else {
        KW_STORED_COL
    };
    get_string_keyword(kw, key, column)
}

// -- Engine struct -----------------------------------------------------------

/// Virtual column engine that maps integer bit-flag columns to Bool arrays.
///
/// For each element in the stored integer column, the virtual Bool value is
/// `(stored & read_mask) != 0`. If the read mask keyword is absent, all bits
/// are considered (mask = `0xFFFF_FFFF`).
///
/// # C++ equivalent
///
/// `BitFlagsEngine<uChar|Short|Int>` in
/// `casacore/tables/DataMan/BitFlagsEngine.h`.
#[derive(Debug)]
pub(crate) struct BitFlagsEngine;

impl VirtualColumnEngine for BitFlagsEngine {
    fn type_name(&self) -> &str {
        "BitFlagsEngine"
    }

    fn materialize(
        &self,
        ctx: &VirtualContext,
        bound_cols: &[(usize, &PlainColumnEntry)],
        rows: &mut [RecordValue],
    ) -> Result<(), StorageError> {
        for &(desc_idx, _pc) in bound_cols {
            let col_desc = &ctx.col_descs[desc_idx];
            let col_name = &col_desc.col_name;
            let kw = &col_desc.keywords;

            // Read stored column name from keywords.
            let stored_col_name = stored_column(kw, col_name)?;

            let backing = ctx
                .col_descs
                .iter()
                .find(|desc| desc.col_name == stored_col_name);
            let read_mask = read_mask(kw, backing.map(|desc| &desc.keywords))?;
            let can_be_undefined = col_desc.is_array && backing.is_some_and(|desc| desc.is_array);

            for (row_idx, row) in rows.iter_mut().enumerate() {
                let stored_value = ctx.rows[row_idx].get(&stored_col_name);
                let virtual_value = match stored_value {
                    Some(v) => apply_bitmask(v, read_mask)?,
                    None if can_be_undefined => continue,
                    None => {
                        return Err(StorageError::FormatMismatch(format!(
                            "BitFlagsEngine: stored column '{stored_col_name}' \
                             not found in row {row_idx}"
                        )));
                    }
                };
                row.push(RecordField::new(col_name.clone(), virtual_value));
            }
        }
        Ok(())
    }
}

// casacore BFEngineMask::makeMask resolves names against the stored
// column each time the engine opens. An existing FLAGSETS supersedes the
// numeric mask even if every requested name has since been removed.
fn read_mask(kw: &RecordValue, stored: Option<&RecordValue>) -> Result<u32, StorageError> {
    let numeric = get_uint32_keyword(kw, KW_READ_MASK).unwrap_or(u32::MAX);
    let Some(Value::Array(ArrayValue::String(keys))) = kw.get("_BitFlagsEngine_ReadMaskKeys")
    else {
        return Ok(numeric);
    };
    if keys.is_empty() {
        return Ok(numeric);
    }
    let Some(sets) = stored.and_then(|kw| kw.get("FLAGSETS")) else {
        return Ok(numeric);
    };
    let Value::Record(sets) = sets else {
        return Err(StorageError::FormatMismatch(
            "BitFlagsEngine: expected FLAGSETS record".into(),
        ));
    };
    let mut mask = 0;
    for key in keys {
        if sets.get(key).is_some() {
            mask |= get_uint32_keyword(sets, key).ok_or_else(|| {
                StorageError::FormatMismatch(format!("invalid FLAGSETS mask for '{key}'"))
            })?;
        }
    }
    Ok(mask)
}

/// Resolve a persisted flag view to the physical cell and effective mask.
/// Symbolic FLAGSETS take precedence exactly as for normal materialization.
pub(super) fn mask_source<'a>(
    columns: &'a [super::table_control::ColumnDescContents],
    view: &super::table_control::ColumnDescContents,
) -> Result<(&'a str, usize, u32), StorageError> {
    let stored = stored_column(&view.keywords, &view.col_name)?;
    let backing = columns
        .iter()
        .find(|d| d.col_name == stored && d.is_array)
        .ok_or_else(|| {
            StorageError::FormatMismatch(format!("missing bit flag array '{stored}'"))
        })?;
    let dtype = backing.require_primitive_type()?;
    use casa_core::PrimitiveType;
    if !matches!(
        dtype,
        PrimitiveType::UInt8 | PrimitiveType::Int16 | PrimitiveType::Int32
    ) {
        return Err(StorageError::ArrayShapeUnavailable("BitFlagsEngine".into()));
    }
    let mask = read_mask(&view.keywords, Some(&backing.keywords))?;
    Ok((
        &backing.col_name,
        dtype.fixed_width_bytes().expect("fixed-width flag storage"),
        mask,
    ))
}

/// Count selected flags directly in the admitted integer cell.
pub(super) fn count_set(array: &ArrayValue, mask: u32) -> Result<usize, StorageError> {
    match array {
        ArrayValue::UInt8(a) => Ok(a.iter().filter(|&&v| v & mask as u8 != 0).count()),
        ArrayValue::Int16(a) => Ok(a.iter().filter(|&&v| v & mask as i16 != 0).count()),
        ArrayValue::Int32(a) => Ok(a.iter().filter(|&&v| v & mask as i32 != 0).count()),
        _ => Err(StorageError::FormatMismatch(
            "unexpected bit flag array type".into(),
        )),
    }
}

// -- Transform logic ---------------------------------------------------------

/// Apply the bitmask transform: `(stored & mask) != 0`.
///
/// Handles both scalar and array stored values of integer types
/// (UInt8, Int16, Int32, UInt16, UInt32, Int64).
fn apply_bitmask(stored: &Value, mask: u32) -> Result<Value, StorageError> {
    match stored {
        Value::Scalar(sv) => {
            let bits = scalar_to_u32(sv)?;
            Ok(Value::Scalar(ScalarValue::Bool((bits & mask) != 0)))
        }
        Value::Array(av) => {
            let bool_arr = array_to_bool(av, mask)?;
            Ok(Value::Array(ArrayValue::Bool(bool_arr)))
        }
        Value::Record(_) => Err(StorageError::FormatMismatch(
            "BitFlagsEngine: cannot apply bitmask to a Record value".to_string(),
        )),
        Value::TableRef(_) => Err(StorageError::FormatMismatch(
            "BitFlagsEngine: cannot apply bitmask to a table reference".to_string(),
        )),
    }
}

/// Convert a scalar integer value to u32 for bitmask operations.
fn scalar_to_u32(sv: &ScalarValue) -> Result<u32, StorageError> {
    match sv {
        ScalarValue::UInt8(v) => Ok(*v as u32),
        ScalarValue::Int16(v) => Ok(u32::from(*v as u16)),
        ScalarValue::Int32(v) => Ok(*v as u32),
        ScalarValue::UInt16(v) => Ok(*v as u32),
        ScalarValue::UInt32(v) => Ok(*v),
        ScalarValue::Int64(v) => Ok(*v as u32),
        other => Err(StorageError::FormatMismatch(format!(
            "BitFlagsEngine: unsupported stored scalar type: {other:?}"
        ))),
    }
}

/// Convert an integer array to a Bool array via bitmask.
fn array_to_bool(av: &ArrayValue, mask: u32) -> Result<ArrayD<bool>, StorageError> {
    match av {
        ArrayValue::UInt8(a) => Ok(a.mapv(|x| (x as u32 & mask) != 0)),
        // BitFlagsEngine<T> narrows its read mask to T before applying it.
        // Widening a negative Short first would invent high flag bits.
        ArrayValue::Int16(a) => Ok(a.mapv(|x| (x & mask as i16) != 0)),
        ArrayValue::Int32(a) => Ok(a.mapv(|x| (x as u32 & mask) != 0)),
        ArrayValue::UInt16(a) => Ok(a.mapv(|x| (x as u32 & mask) != 0)),
        ArrayValue::UInt32(a) => Ok(a.mapv(|x| (x & mask) != 0)),
        ArrayValue::Int64(a) => Ok(a.mapv(|x| (x as u32 & mask) != 0)),
        other => Err(StorageError::FormatMismatch(format!(
            "BitFlagsEngine: unsupported stored array type: {:?}",
            std::mem::discriminant(other)
        ))),
    }
}

// -- Keyword helpers ---------------------------------------------------------

/// Extract a string keyword value.
fn get_string_keyword(kw: &RecordValue, key: &str, col_name: &str) -> Result<String, StorageError> {
    match kw.get(key) {
        Some(Value::Scalar(ScalarValue::String(s))) => Ok(s.clone()),
        Some(_) => Err(StorageError::FormatMismatch(format!(
            "column '{col_name}': keyword '{key}' is not a string"
        ))),
        None => Err(StorageError::FormatMismatch(format!(
            "column '{col_name}': missing keyword '{key}'"
        ))),
    }
}

/// Extract a UInt32 keyword value, supporting promotion from smaller int types.
fn get_uint32_keyword(kw: &RecordValue, key: &str) -> Option<u32> {
    match kw.get(key)? {
        Value::Scalar(ScalarValue::UInt32(v)) => Some(*v),
        Value::Scalar(ScalarValue::Int32(v)) => Some(*v as u32),
        Value::Scalar(ScalarValue::UInt8(v)) => Some(*v as u32),
        Value::Scalar(ScalarValue::Int16(v)) => Some(*v as u32),
        Value::Scalar(ScalarValue::UInt16(v)) => Some(*v as u32),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::{ArrayValue, RecordField, RecordValue, ScalarValue, Value};
    use ndarray::ArrayD;

    /// Build a minimal VirtualContext for testing.
    fn make_context<'a>(
        col_descs: &'a [super::super::table_control::ColumnDescContents],
        rows: &'a [RecordValue],
        nrrow: usize,
    ) -> VirtualContext<'a> {
        VirtualContext {
            col_descs,
            table_keywords: None,
            rows,
            table_path: std::path::Path::new("/tmp/test_bitflags"),
            nrrow,
        }
    }

    fn make_col_desc(
        col_name: &str,
        keywords: RecordValue,
    ) -> super::super::table_control::ColumnDescContents {
        use super::super::data_type::CasacoreDataType;
        super::super::table_control::ColumnDescContents {
            class_name: String::new(),
            col_name: col_name.to_string(),
            comment: String::new(),
            data_manager_type: "BitFlagsEngine<uChar   ".to_string(),
            data_manager_group: "BitFlagsEngine".to_string(),
            data_type: CasacoreDataType::TpBool,
            option: 0,
            nrdim: -1,
            shape: Vec::new(),
            max_length: 0,
            scalar_default: Default::default(),
            keywords,
            is_array: true,
            primitive_type: Some(casa_core::PrimitiveType::Bool),
        }
    }

    fn make_plain_col(seq: u32) -> super::super::table_control::PlainColumnEntry {
        super::super::table_control::PlainColumnEntry {
            original_name: String::new(),
            dm_seq_nr: seq,
            is_array: true,
        }
    }

    #[test]
    fn test_bitflags_uint8_array() {
        // Stored column: UInt8 array [0x01, 0x02, 0x04, 0x08]
        // Read mask: 0x05 (bits 0 and 2)
        // Expected: [true, false, true, false]
        let mut kw = RecordValue::default();
        kw.push(RecordField::new(
            KW_STORED_COL.to_string(),
            Value::Scalar(ScalarValue::String("BIT_FLAGS".to_string())),
        ));
        kw.push(RecordField::new(
            KW_READ_MASK.to_string(),
            Value::Scalar(ScalarValue::UInt32(0x05)),
        ));

        let col_desc = make_col_desc("FLAG", kw);
        let pc = make_plain_col(1);

        let stored_arr =
            ArrayD::from_shape_vec(ndarray::IxDyn(&[4]), vec![0x01u8, 0x02, 0x04, 0x08]).unwrap();
        let mut stored_row = RecordValue::default();
        stored_row.push(RecordField::new(
            "BIT_FLAGS".to_string(),
            Value::Array(ArrayValue::UInt8(stored_arr)),
        ));

        let stored_rows = vec![stored_row];
        let mut rows = vec![RecordValue::default()];

        let descs = [col_desc.clone()];
        let ctx = make_context(&descs, &stored_rows, 1);
        let engine = BitFlagsEngine;
        engine
            .materialize(&ctx, &[(0, &pc)], &mut rows)
            .expect("materialize should succeed");

        let flag_val = rows[0].get("FLAG").expect("FLAG column missing");
        match flag_val {
            Value::Array(ArrayValue::Bool(arr)) => {
                assert_eq!(arr.as_slice().unwrap(), &[true, false, true, false]);
            }
            other => panic!("expected Bool array, got {other:?}"),
        }
    }

    #[test]
    fn test_bitflags_int16_scalar() {
        // Stored: Int16 scalar = 0x0003 (bits 0 and 1 set)
        // Mask: 0x02 (bit 1 only)
        // Expected: true
        let mut kw = RecordValue::default();
        kw.push(RecordField::new(
            KW_STORED_COL.to_string(),
            Value::Scalar(ScalarValue::String("FLAGS_INT".to_string())),
        ));
        kw.push(RecordField::new(
            KW_READ_MASK.to_string(),
            Value::Scalar(ScalarValue::UInt32(0x02)),
        ));

        let col_desc = make_col_desc("FLAG", kw);
        let pc = make_plain_col(1);

        let mut stored_row = RecordValue::default();
        stored_row.push(RecordField::new(
            "FLAGS_INT".to_string(),
            Value::Scalar(ScalarValue::Int16(0x0003)),
        ));

        let stored_rows = vec![stored_row];
        let mut rows = vec![RecordValue::default()];

        let descs = [col_desc.clone()];
        let ctx = make_context(&descs, &stored_rows, 1);
        BitFlagsEngine
            .materialize(&ctx, &[(0, &pc)], &mut rows)
            .unwrap();

        match rows[0].get("FLAG").unwrap() {
            Value::Scalar(ScalarValue::Bool(b)) => assert!(*b),
            other => panic!("expected Bool scalar, got {other:?}"),
        }
    }

    #[test]
    fn test_bitflags_int32_no_match() {
        // Stored: Int32 scalar = 0x0010
        // Mask: 0x000F
        // Expected: false (no overlap)
        let mut kw = RecordValue::default();
        kw.push(RecordField::new(
            KW_STORED_COL.to_string(),
            Value::Scalar(ScalarValue::String("FLAGS32".to_string())),
        ));
        kw.push(RecordField::new(
            KW_READ_MASK.to_string(),
            Value::Scalar(ScalarValue::UInt32(0x000F)),
        ));

        let col_desc = make_col_desc("FLAG", kw);
        let pc = make_plain_col(1);

        let mut stored_row = RecordValue::default();
        stored_row.push(RecordField::new(
            "FLAGS32".to_string(),
            Value::Scalar(ScalarValue::Int32(0x0010)),
        ));

        let stored_rows = vec![stored_row];
        let mut rows = vec![RecordValue::default()];

        let descs = [col_desc.clone()];
        let ctx = make_context(&descs, &stored_rows, 1);
        BitFlagsEngine
            .materialize(&ctx, &[(0, &pc)], &mut rows)
            .unwrap();

        match rows[0].get("FLAG").unwrap() {
            Value::Scalar(ScalarValue::Bool(b)) => assert!(!*b),
            other => panic!("expected Bool scalar, got {other:?}"),
        }
    }

    #[test]
    fn test_bitflags_default_mask_all_bits() {
        // No _BitFlagsEngine_ReadMask keyword → default 0xFFFFFFFF
        // Any non-zero stored value should produce true.
        let mut kw = RecordValue::default();
        kw.push(RecordField::new(
            KW_STORED_COL.to_string(),
            Value::Scalar(ScalarValue::String("FLAGS".to_string())),
        ));

        let col_desc = make_col_desc("FLAG", kw);
        let pc = make_plain_col(1);

        let stored_arr = ArrayD::from_shape_vec(ndarray::IxDyn(&[3]), vec![0u8, 1, 255]).unwrap();
        let mut stored_row = RecordValue::default();
        stored_row.push(RecordField::new(
            "FLAGS".to_string(),
            Value::Array(ArrayValue::UInt8(stored_arr)),
        ));

        let stored_rows = vec![stored_row];
        let mut rows = vec![RecordValue::default()];

        let descs = [col_desc.clone()];
        let ctx = make_context(&descs, &stored_rows, 1);
        BitFlagsEngine
            .materialize(&ctx, &[(0, &pc)], &mut rows)
            .unwrap();

        match rows[0].get("FLAG").unwrap() {
            Value::Array(ArrayValue::Bool(arr)) => {
                assert_eq!(arr.as_slice().unwrap(), &[false, true, true]);
            }
            other => panic!("expected Bool array, got {other:?}"),
        }
    }

    #[test]
    fn test_bitflags_multiple_rows() {
        let mut kw = RecordValue::default();
        kw.push(RecordField::new(
            KW_STORED_COL.to_string(),
            Value::Scalar(ScalarValue::String("BF".to_string())),
        ));
        kw.push(RecordField::new(
            KW_READ_MASK.to_string(),
            Value::Scalar(ScalarValue::UInt32(0x01)),
        ));

        let col_desc = make_col_desc("FLAG", kw);
        let pc = make_plain_col(1);

        let stored_rows: Vec<RecordValue> = (0..3)
            .map(|i| {
                let mut r = RecordValue::default();
                r.push(RecordField::new(
                    "BF".to_string(),
                    Value::Scalar(ScalarValue::UInt8(i as u8)),
                ));
                r
            })
            .collect();

        let mut rows: Vec<RecordValue> = (0..3).map(|_| RecordValue::default()).collect();

        let descs = [col_desc.clone()];
        let ctx = make_context(&descs, &stored_rows, 3);
        BitFlagsEngine
            .materialize(&ctx, &[(0, &pc)], &mut rows)
            .unwrap();

        // Row 0: stored=0, 0&1=0 → false
        // Row 1: stored=1, 1&1=1 → true
        // Row 2: stored=2, 2&1=0 → false
        let expected = [false, true, false];
        for (i, exp) in expected.iter().enumerate() {
            match rows[i].get("FLAG").unwrap() {
                Value::Scalar(ScalarValue::Bool(b)) => assert_eq!(b, exp, "row {i}"),
                other => panic!("row {i}: expected Bool scalar, got {other:?}"),
            }
        }
    }

    #[test]
    fn test_bitflags_uint32_array() {
        let mut kw = RecordValue::default();
        kw.push(RecordField::new(
            KW_STORED_COL.to_string(),
            Value::Scalar(ScalarValue::String("BF32".to_string())),
        ));
        kw.push(RecordField::new(
            KW_READ_MASK.to_string(),
            Value::Scalar(ScalarValue::UInt32(0xFF00)),
        ));

        let col_desc = make_col_desc("FLAG", kw);
        let pc = make_plain_col(1);

        let stored_arr = ArrayD::from_shape_vec(
            ndarray::IxDyn(&[4]),
            vec![0x00FFu32, 0x0100, 0xFF00, 0x0000],
        )
        .unwrap();
        let mut stored_row = RecordValue::default();
        stored_row.push(RecordField::new(
            "BF32".to_string(),
            Value::Array(ArrayValue::UInt32(stored_arr)),
        ));

        let stored_rows = vec![stored_row];
        let mut rows = vec![RecordValue::default()];

        let descs = [col_desc.clone()];
        let ctx = make_context(&descs, &stored_rows, 1);
        BitFlagsEngine
            .materialize(&ctx, &[(0, &pc)], &mut rows)
            .unwrap();

        match rows[0].get("FLAG").unwrap() {
            Value::Array(ArrayValue::Bool(arr)) => {
                assert_eq!(arr.as_slice().unwrap(), &[false, true, true, false]);
            }
            other => panic!("expected Bool array, got {other:?}"),
        }
    }
}

#[test]
fn named_flag_masks_override_numeric_masks_when_flagsets_exist() {
    let mut kw = RecordValue::default();
    kw.upsert(
        "_BaseMappedArrayEngine_StoredColumnName",
        Value::Scalar(ScalarValue::String("BITS".into())),
    );
    assert_eq!(stored_column(&kw, "FLAG").unwrap(), "BITS");
    kw.upsert(KW_READ_MASK, Value::Scalar(ScalarValue::UInt32(2)));
    kw.upsert(
        "_BitFlagsEngine_ReadMaskKeys",
        Value::Array(ArrayValue::String(
            ndarray::arr1(&["one".to_string(), "unused".to_string(), "three".to_string()])
                .into_dyn(),
        )),
    );
    let mut stored = RecordValue::default();
    assert_eq!(read_mask(&kw, Some(&stored)).unwrap(), 2);
    stored.upsert("FLAGSETS", Value::Record(RecordValue::default()));
    assert_eq!(read_mask(&kw, Some(&stored)).unwrap(), 0);
    let mut sets = RecordValue::default();
    sets.upsert("one", Value::Scalar(ScalarValue::UInt32(1)));
    sets.upsert("three", Value::Scalar(ScalarValue::UInt32(4)));
    stored.upsert("FLAGSETS", Value::Record(sets));
    assert_eq!(read_mask(&kw, Some(&stored)).unwrap(), 5);
}
