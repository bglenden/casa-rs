// SPDX-License-Identifier: LGPL-3.0-or-later

use std::borrow::Cow;

use super::*;
use crate::storage::canonical::is_fortran_contiguous;
use crate::storage::cell_elements::{Cell, encode_bools};

pub(crate) fn write_named_stman_file(
    path: &Path,
    seq_nr: u32,
    columns: &[ColumnDescContents],
    rows: &[casa_core::RecordValue],
    byte_order: ByteOrder,
    manager_name: &str,
) -> Result<(), StorageError> {
    let nrrow = u32::try_from(rows.len()).map_err(|_| {
        StorageError::FormatMismatch(format!("StManAipsIO row count {} exceeds u32", rows.len()))
    })?;
    let ncol = u32::try_from(columns.len()).map_err(|_| {
        StorageError::FormatMismatch(format!(
            "StManAipsIO column count {} exceeds u32",
            columns.len()
        ))
    })?;
    let big_endian = byte_order == ByteOrder::BigEndian;

    // Record columns use indirect Vector<uChar> storage (like C++ ScaRecordColData).
    let has_indirect = columns
        .iter()
        .any(|c| c.is_record() || (c.is_array && (c.option & 1) == 0));

    // Create shared array file for indirect columns (version 2 format: path + "i").
    let mut array_writer = if has_indirect {
        // StManAipsIO uses version 1 (with refcount) by default.
        Some(StManArrayFileWriter::create(
            &indirect_array_file_path(path),
            big_endian,
            1,
        )?)
    } else {
        None
    };

    let mut io = AipsIo::open_with_order(path, AipsOpenOption::New, byte_order)?;
    io.putstart("StManAipsIO", 2)?;

    io.put_string(manager_name)?; // stmanName (introduced by version 2)
    io.put_u32(seq_nr)?;
    io.put_u32(0)?; // uniqNr
    io.put_u32(nrrow)?;
    io.put_u32(ncol)?;

    // Per-column data types: C++ stores TpUChar for record columns
    // (ScaRecordColData uses createIndArrColumn(name, TpUChar, "")).
    for col in columns {
        let scalar_dt = if col.is_record() {
            CasacoreDataType::TpUChar
        } else {
            CasacoreDataType::from_primitive_type(col.require_primitive_type()?, false)
        };
        io.put_i32(scalar_dt as i32)?;
    }

    for col in columns {
        write_stman_column(&mut io, col, rows, nrrow, &mut array_writer)?;
    }

    if let Some(ref mut w) = array_writer {
        w.finish()?;
    }

    io.putend()?;
    io.close()?;
    Ok(())
}

pub(super) fn write_stman_column(
    io: &mut AipsIo,
    col_desc: &ColumnDescContents,
    rows: &[casa_core::RecordValue],
    nrrow: u32,
    array_writer: &mut Option<StManArrayFileWriter>,
) -> Result<(), StorageError> {
    let col_name = &col_desc.col_name;
    let is_direct_array = col_desc.is_array && (col_desc.option & 1) != 0;
    let is_indirect_array = col_desc.is_array && !is_direct_array;

    if col_desc.is_record() {
        write_stman_record_as_indirect(io, rows, col_name, array_writer)?;
    } else if is_indirect_array {
        write_stman_indirect_column(io, col_desc, rows, col_name, array_writer)?;
    } else if is_direct_array {
        if col_desc.shape.is_empty() {
            return Err(StorageError::FormatMismatch(format!(
                "direct StManAipsIO array column '{col_name}' must declare a non-empty shape"
            )));
        }
        let (shape, elements_per_row) = checked_shape(&col_desc.shape)?;
        let total_elements = rows
            .len()
            .checked_mul(elements_per_row)
            .and_then(|n| u32::try_from(n).ok())
            .ok_or_else(|| {
                StorageError::FormatMismatch(format!(
                    "direct StManAipsIO column '{col_name}' total elements exceed u32"
                ))
            })?;

        io.putstart("StManColumnArrayAipsIO", 2)?;
        io.putstart("StManColumnAipsIO", 2)?;
        io.put_u32(nrrow)?;

        if nrrow > 0 {
            io.put_u32(nrrow)?; // extent count
            io.put_u32(total_elements)?;
            write_flat_array_column_raw(io, col_desc, rows, col_name, &shape, elements_per_row)?;
        }

        io.putend()?; // StManColumnAipsIO
        io.putend()?; // StManColumnArrayAipsIO
    } else {
        io.putstart("StManColumnAipsIO", 2)?;
        io.put_u32(nrrow)?;

        if nrrow > 0 {
            io.put_u32(nrrow)?;
            write_scalar_column(io, col_desc, rows, col_name)?;
        }

        io.putend()?;
    }

    Ok(())
}

/// Write a variable-shape (indirect) column.
///
/// Corresponds to C++ `StManColumnIndArrayAipsIO::putFile`.
pub(super) fn write_stman_indirect_column(
    io: &mut AipsIo,
    col_desc: &ColumnDescContents,
    rows: &[casa_core::RecordValue],
    col_name: &str,
    array_writer: &mut Option<StManArrayFileWriter>,
) -> Result<(), StorageError> {
    let dt = CasacoreDataType::from_primitive_type(col_desc.require_primitive_type()?, false);

    let writer = array_writer.as_mut().ok_or_else(|| {
        StorageError::FormatMismatch("no array file writer for indirect column".to_string())
    })?;

    let mut offsets = Vec::with_capacity(rows.len());
    for row in rows {
        match row.get(col_name) {
            Some(val @ Value::Array(_)) => {
                offsets.push(writer.write_array(val, dt)?);
            }
            None => offsets.push(0i64),
            Some(other) => {
                return Err(StorageError::FormatMismatch(format!(
                    "expected Array for indirect column '{col_name}', found {:?}",
                    other.kind()
                )));
            }
        }
    }

    write_indirect_offsets_envelope(io, dt, &offsets)
}

/// Write a record column as `StManColumnIndArrayAipsIO` with `TpUChar` data.
///
/// Matches C++ `ScalarRecordColumnData` which calls `createIndArrColumn(name, TpUChar, "")`,
/// storing each record as an AipsIO-serialized `Vector<uChar>` in the indirect array file.
pub(super) fn write_stman_record_as_indirect(
    io: &mut AipsIo,
    rows: &[casa_core::RecordValue],
    col_name: &str,
    array_writer: &mut Option<StManArrayFileWriter>,
) -> Result<(), StorageError> {
    let dt = CasacoreDataType::TpUChar;
    let writer = array_writer.as_mut().ok_or_else(|| {
        StorageError::FormatMismatch(
            "record column requires indirect array writer but none was created".into(),
        )
    })?;

    let mut offsets = Vec::with_capacity(rows.len());
    let empty = RecordValue::default();
    for row in rows {
        let record = match row.get(col_name) {
            Some(Value::Record(record)) => record,
            None => &empty,
            Some(other) => {
                return Err(StorageError::FormatMismatch(format!(
                    "expected Record for column '{col_name}', found {:?}",
                    other.kind()
                )));
            }
        };
        let bytes = table_control::serialize_record_to_uchar(record)?;
        let arr = ndarray::ArrayD::from_shape_vec(ndarray::IxDyn(&[bytes.len()]), bytes)
            .map_err(|e| StorageError::FormatMismatch(format!("record serialize shape: {e}")))?;
        let value = Value::Array(casa_core::ArrayValue::UInt8(arr));
        offsets.push(writer.write_array(&value, dt)?);
    }

    write_indirect_offsets_envelope(io, dt, &offsets)
}

fn write_indirect_offsets_envelope(
    io: &mut AipsIo,
    dt: CasacoreDataType,
    offsets: &[i64],
) -> Result<(), StorageError> {
    let nrrow = u32::try_from(offsets.len()).map_err(|_| {
        StorageError::FormatMismatch(format!(
            "StManColumnIndArrayAipsIO row count {} exceeds u32",
            offsets.len()
        ))
    })?;
    io.putstart("StManColumnIndArrayAipsIO", 2)?;
    io.put_i32(dt as i32)?; // dtype for backward compatibility
    io.put_i32(0)?; // seqnr (not significant for v2)

    io.putstart("StManColumnAipsIO", 2)?;
    io.put_u32(nrrow)?;

    if nrrow > 0 {
        io.put_u32(nrrow)?; // single extent
        for &off in offsets {
            if off < 0 {
                return Err(StorageError::FormatMismatch(format!(
                    "negative indirect array offset {off}"
                )));
            } else if off <= MAX_NARROW_INDIRECT_OFFSET {
                io.put_u32(off as u32)?;
            } else {
                io.put_u32(LARGE_OFFSET_MARKER)?;
                io.put_i64(off)?;
            }
        }
    }

    io.putend()?; // StManColumnAipsIO
    io.putend()?; // StManColumnIndArrayAipsIO
    Ok(())
}

pub(super) fn write_scalar_column(
    io: &mut AipsIo,
    col_desc: &ColumnDescContents,
    rows: &[casa_core::RecordValue],
    col_name: &str,
) -> Result<(), StorageError> {
    let pt = col_desc.require_primitive_type()?;
    let allow_undefined = (col_desc.option & 2) != 0;

    macro_rules! write_scalars {
        ($variant:ident, $default:expr, $put_method:ident, $label:literal) => {{
            let values: Vec<_> = rows
                .iter()
                .map(|r| match r.get(col_name) {
                    Some(Value::Scalar(ScalarValue::$variant(v))) => Ok(v.clone()),
                    None if allow_undefined => Ok($default),
                    _ => Err(StorageError::FormatMismatch(format!(
                        concat!("expected ", $label, " for column {}"),
                        col_name
                    ))),
                })
                .collect::<Result<_, _>>()?;
            io.$put_method(&values, true)?;
        }};
    }

    match pt {
        PrimitiveType::Bool => write_scalars!(Bool, false, put_bool_slice, "Bool"),
        PrimitiveType::UInt8 => write_scalars!(UInt8, 0, put_u8_slice, "UInt8"),
        PrimitiveType::Int16 => write_scalars!(Int16, 0, put_i16_slice, "Int16"),
        PrimitiveType::UInt16 => write_scalars!(UInt16, 0, put_u16_slice, "UInt16"),
        PrimitiveType::Int32 => write_scalars!(Int32, 0, put_i32_slice, "Int32"),
        PrimitiveType::UInt32 => write_scalars!(UInt32, 0, put_u32_slice, "UInt32"),
        PrimitiveType::Int64 => write_scalars!(Int64, 0, put_i64_slice, "Int64"),
        PrimitiveType::Float32 => write_scalars!(Float32, 0.0, put_f32_slice, "Float32"),
        PrimitiveType::Float64 => write_scalars!(Float64, 0.0, put_f64_slice, "Float64"),
        PrimitiveType::Complex32 => write_scalars!(
            Complex32,
            casa_core::Complex32::new(0.0, 0.0),
            put_complex32_slice,
            "Complex32"
        ),
        PrimitiveType::Complex64 => write_scalars!(
            Complex64,
            casa_core::Complex64::new(0.0, 0.0),
            put_complex64_slice,
            "Complex64"
        ),
        PrimitiveType::String => write_scalars!(String, String::new(), put_string_slice, "String"),
    }
    Ok(())
}

fn write_fortran_rows<T: Clone>(
    io: &mut AipsIo,
    rows: &[casa_core::RecordValue],
    col_name: &str,
    shape: &[usize],
    extract: impl Fn(&ArrayValue) -> Option<&ArrayD<T>>,
    label: &str,
    mut put_slice: impl FnMut(&mut AipsIo, &[T]) -> Result<(), StorageError>,
) -> Result<(), StorageError> {
    let mut scratch = Vec::new();
    for row in rows {
        let Some(Value::Array(array)) = row.get(col_name) else {
            return Err(StorageError::FormatMismatch(format!(
                "expected {label} array for column {col_name}"
            )));
        };
        let Some(arr) = extract(array) else {
            return Err(StorageError::FormatMismatch(format!(
                "expected {label} array for column {col_name}"
            )));
        };
        if arr.shape() != shape {
            return Err(StorageError::FormatMismatch(format!(
                "direct array column '{col_name}' cell shape {:?} != expected {shape:?}",
                arr.shape()
            )));
        }
        if is_fortran_contiguous(arr.shape(), arr.strides())
            && let Some(slice) = arr.as_slice_memory_order()
        {
            put_slice(io, slice)?;
        } else {
            scratch.clear();
            scratch.reserve(arr.len().saturating_sub(scratch.capacity()));
            scratch.extend(arr.t().iter().cloned());
            put_slice(io, &scratch)?;
        }
    }
    Ok(())
}

/// Write array column data per-row without count prefix (putNR=false).
/// C++ StManColumnArrayAipsIO writes each row's data with ios.put(nrelem, data, False).
pub(super) fn write_flat_array_column_raw(
    io: &mut AipsIo,
    col_desc: &ColumnDescContents,
    rows: &[casa_core::RecordValue],
    col_name: &str,
    shape: &[usize],
    elements_per_row: usize,
) -> Result<(), StorageError> {
    macro_rules! stream_rows {
        ($variant:ident, $put_method:ident, $label:literal) => {
            write_fortran_rows(
                io,
                rows,
                col_name,
                shape,
                |array| match array {
                    ArrayValue::$variant(arr) => Some(arr),
                    _ => None,
                },
                $label,
                |io, slice| Ok(io.$put_method(slice, false)?),
            )?
        };
    }

    match col_desc.require_primitive_type()? {
        PrimitiveType::Bool => {
            // Each AipsIO Bool put starts on a byte boundary. The unused
            // high bits stay zero as the same fixed-size row is overwritten.
            let mut packed = vec![0; elements_per_row.div_ceil(8)];
            for row in rows {
                let Some(Value::Array(array @ ArrayValue::Bool(arr))) = row.get(col_name) else {
                    return Err(StorageError::FormatMismatch(format!(
                        "expected Bool array for column {col_name}"
                    )));
                };
                if arr.shape() != shape {
                    return Err(StorageError::FormatMismatch(format!(
                        "direct array column '{col_name}' cell shape {:?} != expected {shape:?}",
                        arr.shape()
                    )));
                }
                encode_bools(&mut packed, 0, Cell::Array(array), elements_per_row);
                io.put_u8_slice(&packed, false)?;
            }
        }
        PrimitiveType::UInt8 => stream_rows!(UInt8, put_u8_slice, "UInt8"),
        PrimitiveType::Int16 => stream_rows!(Int16, put_i16_slice, "Int16"),
        PrimitiveType::UInt16 => stream_rows!(UInt16, put_u16_slice, "UInt16"),
        PrimitiveType::Int32 => stream_rows!(Int32, put_i32_slice, "Int32"),
        PrimitiveType::UInt32 => stream_rows!(UInt32, put_u32_slice, "UInt32"),
        PrimitiveType::Int64 => stream_rows!(Int64, put_i64_slice, "Int64"),
        PrimitiveType::Float32 => stream_rows!(Float32, put_f32_slice, "Float32"),
        PrimitiveType::Float64 => stream_rows!(Float64, put_f64_slice, "Float64"),
        PrimitiveType::Complex32 => stream_rows!(Complex32, put_complex32_slice, "Complex32"),
        PrimitiveType::Complex64 => stream_rows!(Complex64, put_complex64_slice, "Complex64"),
        PrimitiveType::String => stream_rows!(String, put_string_slice, "String"),
    }
    Ok(())
}

/// Borrow contiguous Fortran-order data when possible; otherwise pack in
/// logical column-major order (including 0-D arrays, which hold 1 element).
pub(super) fn fortran_cow<T: Clone>(arr: &ArrayD<T>) -> Cow<'_, [T]> {
    if arr.is_empty() {
        return Cow::Borrowed(&[]);
    }
    if is_fortran_contiguous(arr.shape(), arr.strides())
        && let Some(slice) = arr.as_slice_memory_order()
    {
        return Cow::Borrowed(slice);
    }
    Cow::Owned(arr.t().iter().cloned().collect())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::ScalarDefault;
    use ndarray::Axis;

    fn col_desc(
        name: &str,
        data_type: CasacoreDataType,
        primitive_type: Option<PrimitiveType>,
        is_array: bool,
        option: i32,
        shape: Vec<i32>,
    ) -> ColumnDescContents {
        ColumnDescContents {
            class_name: String::new(),
            col_name: name.to_string(),
            comment: String::new(),
            data_manager_type: "StManAipsIO".to_string(),
            data_manager_group: "StandardStMan".to_string(),
            data_type,
            option,
            nrdim: shape.len() as i32,
            shape,
            max_length: 0,
            scalar_default: ScalarDefault::default(),
            keywords: RecordValue::default(),
            is_array,
            primitive_type,
        }
    }

    #[test]
    fn write_rejects_empty_negative_and_mismatched_direct_shapes_and_wrong_kind_indirect() {
        let dir = tempfile::tempdir().unwrap();

        // Empty shape on direct array column
        let empty_direct = vec![col_desc(
            "A",
            CasacoreDataType::TpArrayFloat,
            Some(PrimitiveType::Float32),
            true,
            1,
            vec![],
        )];
        let err = write_named_stman_file(
            &dir.path().join("empty_direct.f0"),
            0,
            &empty_direct,
            &[],
            ByteOrder::BigEndian,
            "",
        )
        .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // Mismatched cell shape on numeric direct array
        let direct_f32 = vec![col_desc(
            "A",
            CasacoreDataType::TpArrayFloat,
            Some(PrimitiveType::Float32),
            true,
            1,
            vec![2, 3],
        )];
        let bad_row = vec![RecordValue::new(vec![casa_core::RecordField::new(
            "A",
            Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(IxDyn(&[3, 2]).f(), vec![1.0; 6]).unwrap(),
            )),
        )])];
        let err = write_named_stman_file(
            &dir.path().join("bad_f32_shape.f0"),
            0,
            &direct_f32,
            &bad_row,
            ByteOrder::BigEndian,
            "",
        )
        .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // Mismatched cell shape on Bool direct array
        let direct_bool = vec![col_desc(
            "F",
            CasacoreDataType::TpArrayBool,
            Some(PrimitiveType::Bool),
            true,
            1,
            vec![2, 3],
        )];
        let bad_bool_row = vec![RecordValue::new(vec![casa_core::RecordField::new(
            "F",
            Value::Array(ArrayValue::Bool(
                ArrayD::from_shape_vec(IxDyn(&[5]).f(), vec![true; 5]).unwrap(),
            )),
        )])];
        let err = write_named_stman_file(
            &dir.path().join("bad_bool_shape.f0"),
            0,
            &direct_bool,
            &bad_bool_row,
            ByteOrder::BigEndian,
            "",
        )
        .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // Wrong-kind cell in indirect array column (Scalar instead of Array)
        let ind_col = vec![col_desc(
            "V",
            CasacoreDataType::TpArrayFloat,
            Some(PrimitiveType::Float32),
            true,
            0,
            vec![],
        )];
        let wrong_ind = vec![RecordValue::new(vec![casa_core::RecordField::new(
            "V",
            Value::Scalar(ScalarValue::Int32(42)),
        )])];
        let err = write_named_stman_file(
            &dir.path().join("wrong_ind.f0"),
            0,
            &ind_col,
            &wrong_ind,
            ByteOrder::BigEndian,
            "",
        )
        .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");

        // Wrong-kind cell in record column
        let rec_col = vec![col_desc(
            "R",
            CasacoreDataType::TpRecord,
            None,
            false,
            0,
            vec![],
        )];
        let wrong_rec = vec![RecordValue::new(vec![casa_core::RecordField::new(
            "R",
            Value::Scalar(ScalarValue::Int32(42)),
        )])];
        let err = write_named_stman_file(
            &dir.path().join("wrong_rec.f0"),
            0,
            &rec_col,
            &wrong_rec,
            ByteOrder::BigEndian,
            "",
        )
        .unwrap_err();
        assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");
    }

    #[test]
    fn write_direct_array_streaming_preserves_fortran_c_and_inverted_axes_and_zero_d_cow() {
        // 0-D ArrayD retains its single element in fortran_cow.
        let scalar_arr = ArrayD::from_elem(IxDyn(&[]), 42i32);
        assert_eq!(fortran_cow(&scalar_arr).as_ref(), &[42i32]);

        // Fortran-contiguous array borrows without cloning.
        let f_arr = ArrayD::from_shape_vec(IxDyn(&[2, 3]).f(), vec![1, 2, 3, 4, 5, 6]).unwrap();
        assert!(matches!(
            fortran_cow(&f_arr),
            Cow::Borrowed(&[1, 2, 3, 4, 5, 6])
        ));

        // Inverted-axis array produces logical Fortran order.
        let mut inv = f_arr.clone();
        inv.invert_axis(Axis(1));
        assert_eq!(fortran_cow(&inv).as_ref(), &[5, 6, 3, 4, 1, 2]);

        // Round-trip mixed C-order, Fortran-order, and inverted-axis rows through write -> read.
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("direct_stream.f0");
        let cols = vec![col_desc(
            "M",
            CasacoreDataType::TpArrayInt,
            Some(PrimitiveType::Int32),
            true,
            1,
            vec![2, 3],
        )];
        let c_arr = ArrayD::from_shape_vec(IxDyn(&[2, 3]), vec![1, 3, 5, 2, 4, 6]).unwrap();
        let rows = vec![
            RecordValue::new(vec![casa_core::RecordField::new(
                "M",
                Value::Array(ArrayValue::Int32(f_arr.clone())),
            )]),
            RecordValue::new(vec![casa_core::RecordField::new(
                "M",
                Value::Array(ArrayValue::Int32(c_arr)),
            )]),
            RecordValue::new(vec![casa_core::RecordField::new(
                "M",
                Value::Array(ArrayValue::Int32(inv.clone())),
            )]),
        ];
        write_named_stman_file(&path, 0, &cols, &rows, ByteOrder::BigEndian, "").unwrap();

        let parsed = read_stman_file(
            &path,
            &[StManColumnInfo {
                is_array: true,
                nrelem: 6,
            }],
            ByteOrder::BigEndian,
        )
        .unwrap();
        let StManColumnData::Flat(raw) = &parsed.columns[0] else {
            panic!("expected Flat direct array");
        };
        assert_eq!(
            extract_row_value(raw, &cols[0], 0, 3).unwrap(),
            Value::Array(ArrayValue::Int32(f_arr.clone()))
        );
        assert_eq!(
            extract_row_value(raw, &cols[0], 1, 3).unwrap(),
            Value::Array(ArrayValue::Int32(f_arr))
        );
        assert_eq!(
            extract_row_value(raw, &cols[0], 2, 3).unwrap(),
            Value::Array(ArrayValue::Int32(inv))
        );
    }

    #[test]
    fn sparse_in_place_save_is_atomic_when_later_column_declines() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("table.f0");
        let cols = vec![
            col_desc(
                "ID",
                CasacoreDataType::TpInt,
                Some(PrimitiveType::Int32),
                false,
                0,
                vec![],
            ),
            col_desc(
                "NAME",
                CasacoreDataType::TpString,
                Some(PrimitiveType::String),
                false,
                0,
                vec![],
            ),
        ];
        let rows = vec![
            RecordValue::new(vec![
                casa_core::RecordField::new("ID", Value::Scalar(ScalarValue::Int32(10))),
                casa_core::RecordField::new("NAME", Value::Scalar(ScalarValue::String("a".into()))),
            ]),
            RecordValue::new(vec![
                casa_core::RecordField::new("ID", Value::Scalar(ScalarValue::Int32(20))),
                casa_core::RecordField::new("NAME", Value::Scalar(ScalarValue::String("b".into()))),
            ]),
        ];
        write_named_stman_file(&path, 0, &cols, &rows, ByteOrder::BigEndian, "").unwrap();
        let before = std::fs::read(&path).unwrap();

        let mut changes = HashMap::new();
        changes.insert(
            "ID",
            vec![(0, Some(Value::Scalar(ScalarValue::Int32(999))))],
        );
        changes.insert(
            "NAME",
            vec![(
                0,
                Some(Value::Scalar(ScalarValue::String("changed".into()))),
            )],
        );
        let saved =
            save_stman_file_rows_in_place(&path, &cols, &changes, ByteOrder::BigEndian).unwrap();
        assert!(!saved, "String column must decline sparse patch");
        assert_eq!(
            std::fs::read(&path).unwrap(),
            before,
            "declined sparse save must leave table.f0 byte-for-byte untouched"
        );

        // Unknown column key must also decline without mutating earlier valid columns.
        let mut unknown = HashMap::new();
        unknown.insert(
            "ID",
            vec![(0, Some(Value::Scalar(ScalarValue::Int32(777))))],
        );
        unknown.insert(
            "MISSING",
            vec![(0, Some(Value::Scalar(ScalarValue::Int32(1))))],
        );
        let saved =
            save_stman_file_rows_in_place(&path, &cols, &unknown, ByteOrder::BigEndian).unwrap();
        assert!(!saved);
        assert_eq!(std::fs::read(&path).unwrap(), before);
    }

    #[test]
    fn sparse_in_place_save_rejects_wrong_direct_array_shape_without_touching_disk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("table.f0");
        let cols = vec![col_desc(
            "MAT",
            CasacoreDataType::TpArrayFloat,
            Some(PrimitiveType::Float32),
            true,
            1,
            vec![2, 2],
        )];
        let cell = |base: f32| {
            Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(
                    IxDyn(&[2, 2]).f(),
                    vec![base, base + 1.0, base + 2.0, base + 3.0],
                )
                .unwrap(),
            ))
        };
        let rows = vec![
            RecordValue::new(vec![casa_core::RecordField::new("MAT", cell(1.0))]),
            RecordValue::new(vec![casa_core::RecordField::new("MAT", cell(10.0))]),
        ];
        write_named_stman_file(&path, 0, &cols, &rows, ByteOrder::BigEndian, "").unwrap();
        let before = std::fs::read(&path).unwrap();

        // Oversized [3, 3] and transposed [4] must both fail without touching table.f0.
        for bad_shape in [vec![3, 3], vec![4]] {
            let count: usize = bad_shape.iter().product();
            let bad = Value::Array(ArrayValue::Float32(
                ArrayD::from_shape_vec(IxDyn(&bad_shape).f(), vec![99.0; count]).unwrap(),
            ));
            let mut changes = HashMap::new();
            changes.insert("MAT", vec![(0, Some(bad))]);
            let err = save_stman_file_rows_in_place(&path, &cols, &changes, ByteOrder::BigEndian)
                .unwrap_err();
            assert!(matches!(err, StorageError::FormatMismatch(_)), "{err:?}");
            assert_eq!(std::fs::read(&path).unwrap(), before);
        }
    }

    #[test]
    fn sparse_in_place_save_handles_missing_fni_all_none_and_v1_indirect() {
        let dir = tempfile::tempdir().unwrap();
        let cols = vec![col_desc(
            "ARR",
            CasacoreDataType::TpArrayFloat,
            Some(PrimitiveType::Float32),
            true,
            0,
            vec![],
        )];

        // Case 1: v2 file with no .f0i on disk (casacore all-undefined table).
        let path = dir.path().join("no_fni.f0");
        let mut io = AipsIo::open(&path, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 2, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.putstart("StManColumnIndArrayAipsIO", 2).unwrap();
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.put_i32(0).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(2).unwrap();
        io.put_u32(2).unwrap();
        io.put_u32(0).unwrap();
        io.put_u32(0).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        // All-None update succeeds without needing .f0i.
        let mut clear = HashMap::new();
        clear.insert("ARR", vec![(0, None)]);
        assert!(save_stman_file_rows_in_place(&path, &cols, &clear, ByteOrder::BigEndian).unwrap());

        // Writing Some(Array) when .f0i does not exist must decline cleanly with Ok(false).
        let before = std::fs::read(&path).unwrap();
        let arr = Value::Array(ArrayValue::Float32(
            ArrayD::from_shape_vec(IxDyn(&[2]).f(), vec![1.0, 2.0]).unwrap(),
        ));
        let mut insert = HashMap::new();
        insert.insert("ARR", vec![(0, Some(arr))]);
        assert!(
            !save_stman_file_rows_in_place(&path, &cols, &insert, ByteOrder::BigEndian).unwrap()
        );
        assert_eq!(std::fs::read(&path).unwrap(), before);

        // Case 2: v1 StManColumnIndArrayAipsIO must decline cleanly with Ok(false).
        let v1_path = dir.path().join("v1.f0");
        let mut io = AipsIo::open(&v1_path, AipsOpenOption::New).unwrap();
        io.putstart("StManAipsIO", 2).unwrap();
        io.put_string("").unwrap();
        for f in [0, 0, 1, 1] {
            io.put_u32(f).unwrap();
        }
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.putstart("StManColumnIndArrayAipsIO", 1).unwrap();
        io.put_i32(CasacoreDataType::TpFloat as i32).unwrap();
        io.put_i32(0).unwrap();
        io.putstart("StManColumnAipsIO", 2).unwrap();
        io.put_u32(1).unwrap();
        io.put_u32(1).unwrap();
        io.put_u32(0).unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.putend().unwrap();
        io.close().unwrap();

        assert!(
            !save_stman_file_rows_in_place(&v1_path, &cols, &insert, ByteOrder::BigEndian).unwrap()
        );
    }
}
