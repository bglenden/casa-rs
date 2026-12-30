// SPDX-License-Identifier: LGPL-3.0-or-later

use super::{AipsIo, AipsIoObjectError, AipsOpenOption, MAGIC_VALUE};
use crate::{ArrayValue, Complex32, Complex64, RecordField, RecordValue, ScalarValue, Value};
use ndarray::{ArrayD, IxDyn};
use std::io::Cursor;
use std::path::PathBuf;

#[test]
fn scalar_put_get_methods_round_trip() {
    let mut writer = AipsIo::new_read_write(Cursor::new(Vec::<u8>::new()));
    writer.putstart("scalars", 7).expect("putstart");
    writer.put_bool(true).expect("put bool");
    writer.put_i8(-3).expect("put i8");
    writer.put_u8(250).expect("put u8");
    writer.put_i16(-1234).expect("put i16");
    writer.put_u16(54321).expect("put u16");
    writer.put_i32(-1_234_567).expect("put i32");
    writer.put_u32(3_456_789).expect("put u32");
    writer.put_i64(-9_876_543_210).expect("put i64");
    writer.put_u64(9_876_543_210).expect("put u64");
    writer.put_f32(3.25).expect("put f32");
    writer.put_f64(-10.5).expect("put f64");
    writer
        .put_complex32(Complex32::new(1.5, -2.5))
        .expect("put complex32");
    writer
        .put_complex64(Complex64::new(10.25, -0.75))
        .expect("put complex64");
    writer.put_string("alpha").expect("put string");
    writer.putend().expect("putend");

    let bytes = writer
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .expect("writer should be cursor")
        .into_inner();

    let mut reader = AipsIo::new_read_only(Cursor::new(bytes));
    assert_eq!(reader.get_next_type().expect("get type"), "scalars");
    assert_eq!(reader.getstart("scalars").expect("getstart"), 7);
    assert!(reader.get_bool().expect("get bool"));
    assert_eq!(reader.get_i8().expect("get i8"), -3);
    assert_eq!(reader.get_u8().expect("get u8"), 250);
    assert_eq!(reader.get_i16().expect("get i16"), -1234);
    assert_eq!(reader.get_u16().expect("get u16"), 54321);
    assert_eq!(reader.get_i32().expect("get i32"), -1_234_567);
    assert_eq!(reader.get_u32().expect("get u32"), 3_456_789);
    assert_eq!(reader.get_i64().expect("get i64"), -9_876_543_210);
    assert_eq!(reader.get_u64().expect("get u64"), 9_876_543_210);
    assert_eq!(reader.get_f32().expect("get f32"), 3.25);
    assert_eq!(reader.get_f64().expect("get f64"), -10.5);
    assert_eq!(
        reader.get_complex32().expect("get complex32"),
        Complex32::new(1.5, -2.5)
    );
    assert_eq!(
        reader.get_complex64().expect("get complex64"),
        Complex64::new(10.25, -0.75)
    );
    assert_eq!(reader.get_string().expect("get string"), "alpha");
    reader.getend().expect("getend");
}

#[test]
fn array_put_get_into_and_getnew_methods_round_trip() {
    let bools = vec![true, false, true, true, false, false, true, false, true];
    let i8s = vec![-5_i8, 0, 7];
    let u8s = vec![1_u8, 200, 255];
    let i16s = vec![-300_i16, 0, 1200];
    let u16s = vec![1_u16, 65535, 32];
    let i32s = vec![-1_000_000_i32, 1, 2];
    let u32s = vec![0_u32, 1_000_000, 4_000_000_000_u32];
    let i64s = vec![-10_i64, 0, 123_456_789_012];
    let u64s = vec![0_u64, 9_999_999_999, 42];
    let f32s = vec![1.25_f32, -2.5, 3.75];
    let f64s = vec![1.25_f64, -2.5, 3.75];
    let c32s = vec![Complex32::new(1.0, -1.0), Complex32::new(2.5, -3.5)];
    let c64s = vec![Complex64::new(1.0, -1.0), Complex64::new(2.5, -3.5)];
    let strings = vec!["aa".to_string(), "".to_string(), "xyz".to_string()];

    let mut writer = AipsIo::new_read_write(Cursor::new(Vec::<u8>::new()));
    writer.putstart("into", 1).expect("putstart into");
    writer
        .put_bool_slice(&bools, false)
        .expect("put bool slice");
    writer.put_i8_slice(&i8s, false).expect("put i8 slice");
    writer.put_u8_slice(&u8s, false).expect("put u8 slice");
    writer.put_i16_slice(&i16s, false).expect("put i16 slice");
    writer.put_u16_slice(&u16s, false).expect("put u16 slice");
    writer.put_i32_slice(&i32s, false).expect("put i32 slice");
    writer.put_u32_slice(&u32s, false).expect("put u32 slice");
    writer.put_i64_slice(&i64s, false).expect("put i64 slice");
    writer.put_u64_slice(&u64s, false).expect("put u64 slice");
    writer.put_f32_slice(&f32s, false).expect("put f32 slice");
    writer.put_f64_slice(&f64s, false).expect("put f64 slice");
    writer
        .put_complex32_slice(&c32s, false)
        .expect("put complex32 slice");
    writer
        .put_complex64_slice(&c64s, false)
        .expect("put complex64 slice");
    writer
        .put_string_slice(&strings, false)
        .expect("put string slice");
    writer.putend().expect("putend into");

    writer.putstart("getnew", 1).expect("putstart getnew");
    writer.put_bool_slice(&bools, true).expect("put bool slice");
    writer.put_i8_slice(&i8s, true).expect("put i8 slice");
    writer.put_u8_slice(&u8s, true).expect("put u8 slice");
    writer.put_i16_slice(&i16s, true).expect("put i16 slice");
    writer.put_u16_slice(&u16s, true).expect("put u16 slice");
    writer.put_i32_slice(&i32s, true).expect("put i32 slice");
    writer.put_u32_slice(&u32s, true).expect("put u32 slice");
    writer.put_i64_slice(&i64s, true).expect("put i64 slice");
    writer.put_u64_slice(&u64s, true).expect("put u64 slice");
    writer.put_f32_slice(&f32s, true).expect("put f32 slice");
    writer.put_f64_slice(&f64s, true).expect("put f64 slice");
    writer
        .put_complex32_slice(&c32s, true)
        .expect("put complex32 slice");
    writer
        .put_complex64_slice(&c64s, true)
        .expect("put complex64 slice");
    writer
        .put_string_slice(&strings, true)
        .expect("put string slice");
    writer.putend().expect("putend getnew");

    let bytes = writer
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .expect("writer should be cursor")
        .into_inner();

    let mut reader = AipsIo::new_read_only(Cursor::new(bytes));

    assert_eq!(reader.getstart("into").expect("getstart into"), 1);
    let mut bools_out = vec![false; bools.len()];
    reader.get_bool_into(&mut bools_out).expect("get bool into");
    assert_eq!(bools_out, bools);

    let mut i8s_out = vec![0_i8; i8s.len()];
    reader.get_i8_into(&mut i8s_out).expect("get i8 into");
    assert_eq!(i8s_out, i8s);
    let mut u8s_out = vec![0_u8; u8s.len()];
    reader.get_u8_into(&mut u8s_out).expect("get u8 into");
    assert_eq!(u8s_out, u8s);
    let mut i16s_out = vec![0_i16; i16s.len()];
    reader.get_i16_into(&mut i16s_out).expect("get i16 into");
    assert_eq!(i16s_out, i16s);
    let mut u16s_out = vec![0_u16; u16s.len()];
    reader.get_u16_into(&mut u16s_out).expect("get u16 into");
    assert_eq!(u16s_out, u16s);
    let mut i32s_out = vec![0_i32; i32s.len()];
    reader.get_i32_into(&mut i32s_out).expect("get i32 into");
    assert_eq!(i32s_out, i32s);
    let mut u32s_out = vec![0_u32; u32s.len()];
    reader.get_u32_into(&mut u32s_out).expect("get u32 into");
    assert_eq!(u32s_out, u32s);
    let mut i64s_out = vec![0_i64; i64s.len()];
    reader.get_i64_into(&mut i64s_out).expect("get i64 into");
    assert_eq!(i64s_out, i64s);
    let mut u64s_out = vec![0_u64; u64s.len()];
    reader.get_u64_into(&mut u64s_out).expect("get u64 into");
    assert_eq!(u64s_out, u64s);
    let mut f32s_out = vec![0_f32; f32s.len()];
    reader.get_f32_into(&mut f32s_out).expect("get f32 into");
    assert_eq!(f32s_out, f32s);
    let mut f64s_out = vec![0_f64; f64s.len()];
    reader.get_f64_into(&mut f64s_out).expect("get f64 into");
    assert_eq!(f64s_out, f64s);
    let mut c32s_out = vec![Complex32::new(0.0, 0.0); c32s.len()];
    reader
        .get_complex32_into(&mut c32s_out)
        .expect("get complex32 into");
    assert_eq!(c32s_out, c32s);
    let mut c64s_out = vec![Complex64::new(0.0, 0.0); c64s.len()];
    reader
        .get_complex64_into(&mut c64s_out)
        .expect("get complex64 into");
    assert_eq!(c64s_out, c64s);
    let mut strings_out = vec![String::new(); strings.len()];
    reader
        .get_string_into(&mut strings_out)
        .expect("get string into");
    assert_eq!(strings_out, strings);
    reader.getend().expect("getend into");

    assert_eq!(reader.getstart("getnew").expect("getstart getnew"), 1);
    assert_eq!(reader.getnew_bool().expect("getnew bool"), bools);
    assert_eq!(reader.getnew_i8().expect("getnew i8"), i8s);
    assert_eq!(reader.getnew_u8().expect("getnew u8"), u8s);
    assert_eq!(reader.getnew_i16().expect("getnew i16"), i16s);
    assert_eq!(reader.getnew_u16().expect("getnew u16"), u16s);
    assert_eq!(reader.getnew_i32().expect("getnew i32"), i32s);
    assert_eq!(reader.getnew_u32().expect("getnew u32"), u32s);
    assert_eq!(reader.getnew_i64().expect("getnew i64"), i64s);
    assert_eq!(reader.getnew_u64().expect("getnew u64"), u64s);
    assert_eq!(reader.getnew_f32().expect("getnew f32"), f32s);
    assert_eq!(reader.getnew_f64().expect("getnew f64"), f64s);
    assert_eq!(reader.getnew_complex32().expect("getnew complex32"), c32s);
    assert_eq!(reader.getnew_complex64().expect("getnew complex64"), c64s);
    assert_eq!(reader.getnew_string().expect("getnew string"), strings);
    reader.getend().expect("getend getnew");
}

#[test]
fn nested_object_framing_round_trip() {
    let mut writer = AipsIo::new_read_write(Cursor::new(Vec::<u8>::new()));
    writer.putstart("outer", 1).expect("putstart outer");
    writer.put_i32(11).expect("put outer pre");
    writer.putstart("inner", 2).expect("putstart inner");
    writer.put_string("nested").expect("put inner");
    writer.putend().expect("putend inner");
    writer.put_i32(22).expect("put outer post");
    writer.putend().expect("putend outer");

    let bytes = writer
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .expect("writer should be cursor")
        .into_inner();
    let mut reader = AipsIo::new_read_only(Cursor::new(bytes));

    assert_eq!(reader.get_next_type().expect("next outer"), "outer");
    assert_eq!(reader.get_next_type().expect("next outer cached"), "outer");
    assert_eq!(reader.getstart("outer").expect("getstart outer"), 1);
    assert_eq!(reader.get_i32().expect("outer pre"), 11);
    assert_eq!(reader.get_next_type().expect("next inner"), "inner");
    assert_eq!(reader.get_next_type().expect("next inner cached"), "inner");
    assert_eq!(reader.getstart("inner").expect("getstart inner"), 2);
    assert_eq!(reader.get_string().expect("inner payload"), "nested");
    reader.getend().expect("getend inner");
    assert_eq!(reader.get_i32().expect("outer post"), 22);
    reader.getend().expect("getend outer");
}

#[test]
fn put_get_value_round_trip_for_record_with_nested_values() {
    let matrix =
        ArrayD::from_shape_vec(IxDyn(&[2, 2]), vec![1_i32, 2_i32, 3_i32, 4_i32]).expect("shape");
    let cube = ArrayD::from_shape_vec(
        IxDyn(&[2, 1, 3]),
        vec![
            "a".to_string(),
            "b".to_string(),
            "c".to_string(),
            "d".to_string(),
            "e".to_string(),
            "f".to_string(),
        ],
    )
    .expect("shape");

    let value = Value::Record(RecordValue::new(vec![
        RecordField::new("flag", Value::Scalar(ScalarValue::Bool(true))),
        RecordField::new("matrix", Value::Array(ArrayValue::Int32(matrix))),
        RecordField::new(
            "nested",
            Value::Record(RecordValue::new(vec![
                RecordField::new("name", Value::Scalar(ScalarValue::String("alpha".into()))),
                RecordField::new("cube", Value::Array(ArrayValue::String(cube))),
            ])),
        ),
    ]));

    let mut writer = AipsIo::new_read_write(Cursor::new(Vec::<u8>::new()));
    writer.putstart("value", 1).expect("putstart");
    writer.put_value(&value).expect("put value");
    writer.putend().expect("putend");

    let bytes = writer
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .expect("writer should be cursor")
        .into_inner();

    let mut reader = AipsIo::new_read_only(Cursor::new(bytes));
    assert_eq!(reader.get_next_type().expect("type"), "value");
    assert_eq!(reader.getstart("value").expect("start"), 1);
    let decoded = reader.get_value().expect("get value");
    assert_eq!(decoded, value);
    reader.getend().expect("getend");
}

/// A Fortran-layout array (as tables read them) and a strided view
/// round-trip by logical element, not by memory order.
#[test]
fn put_get_value_keeps_logical_elements_whatever_the_layout() {
    use ndarray::{ShapeBuilder, s};
    let at = |index: IxDyn| (index[0] * 10 + index[1]) as f64;
    let fortran = ArrayD::from_shape_fn(IxDyn(&[2, 3]).f(), at);
    let strided = ArrayD::from_shape_fn(IxDyn(&[2, 6]), at)
        .slice_move(s![.., ..;2])
        .into_dyn();
    for array in [fortran, strided] {
        let value = Value::Array(ArrayValue::Float64(array));
        let mut writer = AipsIo::new_read_write(Cursor::new(Vec::<u8>::new()));
        writer.putstart("value", 1).expect("putstart");
        writer.put_value(&value).expect("put value");
        writer.putend().expect("putend");
        let bytes = writer
            .into_inner_typed::<Cursor<Vec<u8>>>()
            .expect("writer should be cursor")
            .into_inner();
        let mut reader = AipsIo::new_read_only(Cursor::new(bytes));
        assert_eq!(reader.getstart("value").expect("start"), 1);
        assert_eq!(reader.get_value().expect("get value"), value);
        reader.getend().expect("getend");
    }
}

#[test]
fn dynamic_arrays_respect_object_bounds_before_allocation() {
    use crate::{ByteOrder, PrimitiveType};
    for order in [ByteOrder::BigEndian, ByteOrder::LittleEndian] {
        // One dimension and one payload byte follow the rank. On failure,
        // the first incomplete section should still be unread.
        for (primitive, rank, count, unread) in [
            (PrimitiveType::Float64, 1, usize::MAX as u64, 1),
            (PrimitiveType::Float64, 1, 1, 1),
            (PrimitiveType::String, 1, 1, 1),
            (PrimitiveType::Bool, 1, 9, 1),
            (PrimitiveType::Bool, 1, 8, 0),
            (PrimitiveType::UInt8, 2, 1, 9),
        ] {
            let mut writer =
                AipsIo::new_write_only_with_order(Cursor::new(Vec::<u8>::new()), order);
            writer.putstart("value", 1).unwrap();
            writer.put_u8(super::VALUE_KIND_ARRAY).unwrap();
            writer.put_u8(super::primitive_type_tag(primitive)).unwrap();
            writer.put_u32(rank).unwrap();
            writer.put_u64(count).unwrap();
            writer.put_u8(1).unwrap();
            writer.putend().unwrap();

            let bytes = writer
                .into_inner_typed::<Cursor<Vec<u8>>>()
                .unwrap()
                .into_inner();
            let mut reader = AipsIo::new_read_only_with_order(Cursor::new(bytes), order);
            reader.getstart("value").unwrap();
            if unread == 0 {
                let Value::Array(ArrayValue::Bool(flags)) = reader.get_value().unwrap() else {
                    panic!("expected packed flags");
                };
                assert_eq!(flags.shape(), &[8]);
                assert!(flags[[0]]);
                reader.getend().unwrap();
            } else {
                assert!(matches!(
                    reader.get_value(),
                    Err(AipsIoObjectError::ReadBeyondEndOfObject)
                ));
                assert_eq!(reader.remaining_object_bytes().unwrap(), Some(unread));
            }
        }
    }
}

#[test]
fn get_value_rejects_unknown_value_kind_tag() {
    let mut writer = AipsIo::new_read_write(Cursor::new(Vec::<u8>::new()));
    writer.putstart("value", 1).expect("putstart");
    writer.put_u8(99).expect("write invalid kind tag");
    writer.putend().expect("putend");

    let bytes = writer
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .expect("writer should be cursor")
        .into_inner();
    let mut reader = AipsIo::new_read_only(Cursor::new(bytes));
    assert_eq!(reader.getstart("value").expect("start"), 1);

    let err = reader
        .get_value()
        .expect_err("unknown kind tags should fail");
    assert!(matches!(err, AipsIoObjectError::InvalidValueKindTag(99)));
}

#[test]
fn old_mode_rejects_putstart() {
    let path = temp_file("old_mode_rejects_putstart.data");
    {
        let mut io = AipsIo::open(&path, AipsOpenOption::New).expect("create temp file");
        io.close().expect("close");
    }

    let mut io = AipsIo::open(&path, AipsOpenOption::Old).expect("open old");
    let err = io
        .putstart("abc", 1)
        .expect_err("old mode should be read-only");
    assert!(matches!(err, AipsIoObjectError::PutStartUnavailable));
    let _ = std::fs::remove_file(path);
}

#[test]
fn new_no_replace_errors_if_file_exists() {
    let path = temp_file("new_no_replace_exists.data");
    {
        let mut io = AipsIo::open(&path, AipsOpenOption::New).expect("create file");
        io.close().expect("close");
    }
    let result = AipsIo::open(&path, AipsOpenOption::NewNoReplace);
    assert!(matches!(result, Err(AipsIoObjectError::Io(_))));
    let _ = std::fs::remove_file(path);
}

#[test]
fn delete_mode_removes_file_on_close() {
    let path = temp_file("delete_mode_removes_file.data");
    {
        let mut io = AipsIo::open(&path, AipsOpenOption::New).expect("create file");
        io.close().expect("close");
    }
    assert!(path.exists());

    let mut io = AipsIo::open(&path, AipsOpenOption::Delete).expect("open delete");
    io.close().expect("close delete");
    assert!(!path.exists());
}

#[test]
fn append_mode_appends_new_object() {
    let path = temp_file("append_mode_appends.data");

    {
        let mut io = AipsIo::open(&path, AipsOpenOption::New).expect("create file");
        io.putstart("obj", 1).expect("putstart");
        io.put_i32(11).expect("put value");
        io.putend().expect("putend");
        io.close().expect("close");
    }

    {
        let mut io = AipsIo::open(&path, AipsOpenOption::Append).expect("append open");
        io.putstart("obj", 1).expect("putstart");
        io.put_i32(22).expect("put value");
        io.putend().expect("putend");
        io.close().expect("close");
    }

    {
        let mut io = AipsIo::open(&path, AipsOpenOption::Old).expect("read open");
        assert_eq!(io.getstart("obj").expect("getstart first"), 1);
        assert_eq!(io.get_i32().expect("get first"), 11);
        io.getend().expect("getend first");

        assert_eq!(io.getstart("obj").expect("getstart second"), 1);
        assert_eq!(io.get_i32().expect("get second"), 22);
        io.getend().expect("getend second");
        io.close().expect("close");
    }

    let _ = std::fs::remove_file(path);
}

#[test]
fn append_mode_backpatches_length_in_place() {
    let path = temp_file("append_mode_backpatches_length.data");

    {
        let mut io = AipsIo::open(&path, AipsOpenOption::New).expect("create file");
        io.putstart("obj", 1).expect("putstart");
        io.put_i32(11).expect("put value");
        io.putend().expect("putend");
        io.close().expect("close");
    }

    {
        let mut io = AipsIo::open(&path, AipsOpenOption::Append).expect("append open");
        io.putstart("obj", 1).expect("putstart");
        io.put_i32(22).expect("put value");
        io.putend().expect("putend");
        io.close().expect("close");
    }

    let (second_obj_magic_offset, second_obj_len, end_pos_after_second) = {
        let mut io = AipsIo::open(&path, AipsOpenOption::Old).expect("read open");
        assert_eq!(io.getstart("obj").expect("getstart first"), 1);
        assert_eq!(io.get_i32().expect("get first"), 11);
        io.getend().expect("getend first");

        let second_obj_magic_offset = io.getpos().expect("offset before second object");
        assert_eq!(io.getstart("obj").expect("getstart second"), 1);
        assert_eq!(io.get_i32().expect("get second"), 22);
        let second_obj_len = io.getend().expect("getend second");
        let end_pos_after_second = io.getpos().expect("position after second object");
        io.close().expect("close");

        (
            second_obj_magic_offset,
            second_obj_len,
            end_pos_after_second,
        )
    };

    let raw = std::fs::read(&path).expect("read file bytes");
    let offset = second_obj_magic_offset as usize;
    let magic_field = u32::from_be_bytes(
        raw[offset..offset + 4]
            .try_into()
            .expect("magic field slice"),
    );
    assert_eq!(
        magic_field, MAGIC_VALUE,
        "each top-level object starts with magic"
    );

    let len_field = u32::from_be_bytes(
        raw[offset + 4..offset + 8]
            .try_into()
            .expect("length field slice"),
    );
    assert_ne!(
        len_field, MAGIC_VALUE,
        "append writes must backpatch object length in place"
    );
    assert_eq!(
        len_field, second_obj_len,
        "backpatched length must match encoded object size"
    );

    let file_len = std::fs::metadata(&path).expect("file metadata").len();
    assert_eq!(
        file_len, end_pos_after_second,
        "append writes should not leave trailing bytes from failed backpatch"
    );

    let _ = std::fs::remove_file(path);
}

#[test]
fn close_marks_stream_as_not_open() {
    let path = temp_file("close_marks_not_open.data");
    let mut io = AipsIo::open(&path, AipsOpenOption::New).expect("open");
    io.close().expect("close");
    let err = io.getpos().expect_err("closed stream should reject getpos");
    assert!(matches!(err, AipsIoObjectError::NotOpen));
    let _ = std::fs::remove_file(path);
}

#[test]
fn malformed_counts_reject_before_allocating_in_string_getnew_record_and_truncated_streams() {
    use crate::ByteOrder;

    // 1. Bounded 21-byte frame claiming 2 GiB string -> ReadBeyondEndOfObject
    let mut w = AipsIo::new_write_only(Cursor::new(Vec::<u8>::new()));
    w.putstart("S", 1).unwrap();
    w.put_u32(0x7fff_ffff).unwrap();
    w.putend().unwrap();
    let bytes = w
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .unwrap()
        .into_inner();
    let mut r = AipsIo::new_read_only(Cursor::new(bytes));
    r.getstart("S").unwrap();
    assert!(matches!(
        r.get_string(),
        Err(AipsIoObjectError::ReadBeyondEndOfObject)
    ));

    // 2. Bounded 21-byte frame claiming 100M Complex64 / String / Bool via getnew_*
    let mut w = AipsIo::new_write_only(Cursor::new(Vec::<u8>::new()));
    w.putstart("A", 1).unwrap();
    w.put_u32(100_000_000).unwrap();
    w.putend().unwrap();
    let bytes = w
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .unwrap()
        .into_inner();
    for check in [
        (|io: &mut AipsIo| io.getnew_complex64().map(|_| ())) as fn(&mut AipsIo) -> _,
        |io: &mut AipsIo| io.getnew_string().map(|_| ()),
        |io: &mut AipsIo| io.getnew_bool().map(|_| ()),
        |io: &mut AipsIo| io.getnew_u64().map(|_| ()),
    ] {
        let mut r = AipsIo::new_read_only(Cursor::new(bytes.clone()));
        r.getstart("A").unwrap();
        assert!(matches!(
            check(&mut r),
            Err(AipsIoObjectError::ReadBeyondEndOfObject)
        ));
    }

    // 3. Bounded 22-byte frame claiming 100M RecordValue fields
    let mut w = AipsIo::new_write_only(Cursor::new(Vec::<u8>::new()));
    w.putstart("R", 1).unwrap();
    w.put_u8(super::VALUE_KIND_RECORD).unwrap();
    w.put_u32(100_000_000).unwrap();
    w.putend().unwrap();
    let bytes = w
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .unwrap()
        .into_inner();
    let mut r = AipsIo::new_read_only(Cursor::new(bytes));
    r.getstart("R").unwrap();
    assert!(matches!(
        r.get_value(),
        Err(AipsIoObjectError::ReadBeyondEndOfObject)
    ));

    // 4. Truncated stream with forged huge object_len (and unknown-length sentinel MAGIC_VALUE)
    for declared in [2_000_000_000_u32, MAGIC_VALUE] {
        // Forged huge string within declared object length on a truncated stream
        let mut raw = Vec::new();
        raw.extend_from_slice(&MAGIC_VALUE.to_be_bytes());
        raw.extend_from_slice(&declared.to_be_bytes());
        raw.extend_from_slice(&1_u32.to_be_bytes());
        raw.push(b'S');
        raw.extend_from_slice(&1_u32.to_be_bytes());
        raw.extend_from_slice(&1_000_000_000_u32.to_be_bytes());
        let mut r = AipsIo::new_read_only_with_order(Cursor::new(raw), ByteOrder::BigEndian);
        r.getstart("S").unwrap();
        assert!(matches!(
            r.get_string(),
            Err(AipsIoObjectError::Io(ref io)) if io.kind() == std::io::ErrorKind::UnexpectedEof
        ));

        // Forged huge dynamic Float64 array
        let mut raw = Vec::new();
        raw.extend_from_slice(&MAGIC_VALUE.to_be_bytes());
        raw.extend_from_slice(&declared.to_be_bytes());
        raw.extend_from_slice(&1_u32.to_be_bytes());
        raw.push(b'V');
        raw.extend_from_slice(&1_u32.to_be_bytes());
        raw.push(super::VALUE_KIND_ARRAY);
        raw.push(super::primitive_type_tag(crate::PrimitiveType::Float64));
        raw.extend_from_slice(&1_u32.to_be_bytes());
        raw.extend_from_slice(&100_000_000_u64.to_be_bytes());
        let mut r = AipsIo::new_read_only(Cursor::new(raw));
        r.getstart("V").unwrap();
        assert!(matches!(
            r.get_value(),
            Err(AipsIoObjectError::Io(ref io)) if io.kind() == std::io::ErrorKind::UnexpectedEof
        ));
    }
}

#[test]
fn framing_state_machine_rejects_cross_mode_and_misordered_calls() {
    let mut w = AipsIo::new_write_only(Cursor::new(Vec::<u8>::new()));
    w.putstart("Outer", 1).unwrap();
    w.putstart("Inner", 42).unwrap();
    w.put_u32(99).unwrap();
    w.putend().unwrap();
    w.putend().unwrap();
    let bytes = w
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .unwrap()
        .into_inner();

    // 1. putend() during read must return NoPutStart and NEVER clobber offset 0 magic.
    let mut io = AipsIo::new_read_write(Cursor::new(bytes.clone()));
    assert_eq!(io.getstart("Outer").unwrap(), 1);
    assert!(matches!(io.putend(), Err(AipsIoObjectError::NoPutStart)));
    let inner_bytes = io
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .unwrap()
        .into_inner();
    assert_eq!(&inner_bytes[0..4], &MAGIC_VALUE.to_be_bytes());

    // 2. getend() during putstart must return NoGetStart and preserve active write.
    let mut io = AipsIo::new_read_write(Cursor::new(Vec::<u8>::new()));
    io.putstart("Obj", 1).unwrap();
    assert!(matches!(io.getend(), Err(AipsIoObjectError::NoGetStart)));
    io.put_u32(7).unwrap();
    io.putend().unwrap();

    // 3. putstart() after get_next_type() must fail cleanly without breaking subsequent getstart().
    let mut io = AipsIo::new_read_write(Cursor::new(bytes.clone()));
    assert_eq!(io.get_next_type().unwrap(), "Outer");
    assert!(matches!(
        io.putstart("Other", 1),
        Err(AipsIoObjectError::PutStartUnavailable)
    ));
    assert_eq!(io.getstart("Outer").unwrap(), 1);

    // 4. Nested get_next_type() must block raw get_* and getend() until getstart() is called.
    assert_eq!(io.get_next_type().unwrap(), "Inner");
    assert!(matches!(io.get_u32(), Err(AipsIoObjectError::NoGetStart)));
    assert!(matches!(io.getend(), Err(AipsIoObjectError::NoGetStart)));
    assert_eq!(io.getstart("Inner").unwrap(), 42);
    assert_eq!(io.get_u32().unwrap(), 99);
    io.getend().unwrap();
    io.getend().unwrap();

    // 5. Failed get_next_type() at level 0 restores swget=0 so unframed get fails and putstart works.
    let mut io = AipsIo::new_read_write(Cursor::new(vec![0x12, 0x34, 0x56, 0x78, 1, 2, 3, 4]));
    assert!(matches!(
        io.get_next_type(),
        Err(AipsIoObjectError::NoMagicValueFound)
    ));
    assert!(matches!(io.get_u32(), Err(AipsIoObjectError::NoGetStart)));
    io.setpos(0).unwrap();
    io.putstart("Recovered", 1).unwrap();
    io.putend().unwrap();
}

#[test]
fn nested_object_cannot_exceed_parent_frame_and_skip_bytes_rejects_eof() {
    let mut w = AipsIo::new_write_only(Cursor::new(Vec::<u8>::new()));
    w.putstart("Outer", 1).unwrap();
    w.putstart("Inner", 1).unwrap();
    w.put_u32(7).unwrap();
    w.putend().unwrap();
    w.putend().unwrap();
    let mut bytes = w
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .unwrap()
        .into_inner();
    let inner_name = bytes.windows(5).position(|p| p == b"Inner").unwrap();
    let inner_len_off = inner_name - 8;
    for bad_len in [1_000_000_000_u32, MAGIC_VALUE] {
        bytes[inner_len_off..inner_len_off + 4].copy_from_slice(&bad_len.to_be_bytes());
        let mut r = AipsIo::new_read_only(Cursor::new(bytes.clone()));
        assert_eq!(r.getstart("Outer").unwrap(), 1);
        assert!(matches!(
            r.getstart("Inner"),
            Err(AipsIoObjectError::ReadBeyondEndOfObject)
        ));
    }

    // Truncated stream with valid declared length: skip_bytes must return UnexpectedEof.
    let mut raw = Vec::new();
    raw.extend_from_slice(&MAGIC_VALUE.to_be_bytes());
    raw.extend_from_slice(&1000_u32.to_be_bytes());
    raw.extend_from_slice(&5_u32.to_be_bytes());
    raw.extend_from_slice(b"Block");
    raw.extend_from_slice(&1_u32.to_be_bytes());
    let mut r = AipsIo::new_read_only(Cursor::new(raw));
    assert_eq!(r.getstart("Block").unwrap(), 1);
    let pos_before = r.getpos().unwrap();
    let rem = r.remaining_object_bytes().unwrap().unwrap();
    assert!(matches!(
        r.skip_bytes(rem),
        Err(AipsIoObjectError::Io(ref io)) if io.kind() == std::io::ErrorKind::UnexpectedEof
    ));
    assert_eq!(r.getpos().unwrap(), pos_before);
    assert_eq!(r.remaining_object_bytes().unwrap(), Some(rem));
}

#[test]
fn empty_slices_enforce_putstart_and_getstart() {
    let mut io = AipsIo::new_read_write(Cursor::new(Vec::<u8>::new()));
    assert!(matches!(
        io.put_bool_slice(&[], false),
        Err(AipsIoObjectError::NoPutStart)
    ));
    assert!(matches!(
        io.put_i32_slice(&[], false),
        Err(AipsIoObjectError::NoPutStart)
    ));
    assert!(matches!(
        io.put_complex64_slice(&[], false),
        Err(AipsIoObjectError::NoPutStart)
    ));
    assert!(matches!(
        io.put_string_slice(&[], false),
        Err(AipsIoObjectError::NoPutStart)
    ));
    assert!(matches!(
        io.get_i32_into(&mut []),
        Err(AipsIoObjectError::NoGetStart)
    ));
    assert!(matches!(
        io.get_string_into(&mut []),
        Err(AipsIoObjectError::NoGetStart)
    ));
}

#[test]
fn deeply_nested_record_value_returns_error_instead_of_stack_overflow() {
    let depth = super::MAX_VALUE_NESTING_DEPTH + 10;
    let mut w = AipsIo::new_write_only(Cursor::new(Vec::<u8>::new()));
    w.putstart("Deep", 1).unwrap();
    for _ in 0..depth {
        w.put_u8(super::VALUE_KIND_RECORD).unwrap();
        w.put_u32(1).unwrap();
        w.put_u32(0).unwrap();
    }
    w.put_u8(super::VALUE_KIND_SCALAR).unwrap();
    w.put_u8(super::primitive_type_tag(crate::PrimitiveType::Bool))
        .unwrap();
    w.put_bool(true).unwrap();
    w.putend().unwrap();
    let bytes = w
        .into_inner_typed::<Cursor<Vec<u8>>>()
        .unwrap()
        .into_inner();
    let mut r = AipsIo::new_read_only(Cursor::new(bytes));
    r.getstart("Deep").unwrap();
    assert!(matches!(
        r.get_value(),
        Err(AipsIoObjectError::InvalidFrame(_))
    ));
}

#[test]
fn close_propagates_flush_errors_and_drop_removes_scratch_and_delete_files() {
    use std::io::{Error, ErrorKind, Read, Seek, SeekFrom, Write};

    struct FailFlush(Cursor<Vec<u8>>);
    impl Read for FailFlush {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            self.0.read(buf)
        }
    }
    impl Write for FailFlush {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0.write(buf)
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Err(Error::new(ErrorKind::StorageFull, "simulated ENOSPC"))
        }
    }
    impl Seek for FailFlush {
        fn seek(&mut self, pos: SeekFrom) -> std::io::Result<u64> {
            self.0.seek(pos)
        }
    }

    let mut io = AipsIo::new_write_only(FailFlush(Cursor::new(Vec::new())));
    io.putstart("Obj", 1).unwrap();
    io.put_u32(1).unwrap();
    io.putend().unwrap();
    let err = io.close().expect_err("close must propagate flush error");
    assert!(matches!(
        err,
        AipsIoObjectError::Io(ref io_err) if io_err.kind() == ErrorKind::StorageFull
    ));
    assert!(!io.is_open());

    let scratch_path = temp_file("drop_removes_scratch.data");
    {
        let mut scratch = AipsIo::open(&scratch_path, AipsOpenOption::Scratch).unwrap();
        scratch.putstart("Tmp", 1).unwrap();
        scratch.putend().unwrap();
        assert!(scratch_path.exists());
    }
    assert!(
        !scratch_path.exists(),
        "Scratch file must be deleted on Drop"
    );

    let delete_path = temp_file("drop_removes_delete.data");
    {
        let mut created = AipsIo::open(&delete_path, AipsOpenOption::New).unwrap();
        created.close().unwrap();
    }
    assert!(delete_path.exists());
    {
        let _del = AipsIo::open(&delete_path, AipsOpenOption::Delete).unwrap();
    }
    assert!(!delete_path.exists(), "Delete file must be deleted on Drop");
}

#[test]
fn read_buffered_file_stream_position_preserves_bufreader_buffer() {
    use std::io::{BufReader, Read, Seek};

    let path = temp_file("read_buffered_stream_pos.data");
    std::fs::write(&path, vec![0x5a_u8; 256]).unwrap();
    let file = std::fs::File::open(&path).unwrap();
    let mut buffered = super::ReadBufferedFile(BufReader::new(file));
    let mut first = [0_u8; 4];
    buffered.read_exact(&mut first).unwrap();
    assert_eq!(buffered.0.buffer().len(), 252);
    assert_eq!(buffered.stream_position().unwrap(), 4);
    assert_eq!(
        buffered.0.buffer().len(),
        252,
        "stream_position must not discard buffered bytes"
    );
    let _ = std::fs::remove_file(path);
}

#[test]
fn reopen_and_open_file_preserve_little_endian_byte_order() {
    use crate::ByteOrder;

    let path = temp_file("reopen_preserves_le.data");
    let mut io = AipsIo::open_with_order(&path, AipsOpenOption::New, ByteOrder::LittleEndian)
        .expect("open LE");
    io.putstart("Obj", 3).unwrap();
    io.put_u32(0x0102_0304).unwrap();
    io.putend().unwrap();

    io.reopen(&path, AipsOpenOption::Old).unwrap();
    assert_eq!(io.byte_order(), ByteOrder::LittleEndian);
    assert_eq!(io.getstart("Obj").unwrap(), 3);
    assert_eq!(io.get_u32().unwrap(), 0x0102_0304);
    io.getend().unwrap();

    io.close().unwrap();
    io.open_file(&path, AipsOpenOption::Old).unwrap();
    assert_eq!(io.byte_order(), ByteOrder::LittleEndian);
    assert_eq!(io.getstart("Obj").unwrap(), 3);
    assert_eq!(io.get_u32().unwrap(), 0x0102_0304);
    io.getend().unwrap();
    io.close().unwrap();
    let _ = std::fs::remove_file(path);
}

#[test]
fn multi_chunk_slices_strings_and_fortran_arrays_round_trip_both_byte_orders() {
    use crate::ByteOrder;
    use ndarray::ShapeBuilder;

    let big_bools: Vec<bool> = (0..70_003).map(|i| (i % 7 == 0) || (i % 13 == 3)).collect();
    let big_complex: Vec<Complex64> = (0..1_200)
        .map(|i| Complex64::new(i as f64 * 0.25, -(i as f64) * 0.5))
        .collect();
    let big_string = "ab".repeat(40_000); // 80 KiB > MAX_INITIAL_ALLOC_BYTES
    let fortran_bool = ArrayD::from_shape_fn(IxDyn(&[3, 5]).f(), |ix| (ix[0] + ix[1]) % 2 == 0);
    let fortran_c64 = ArrayD::from_shape_fn(IxDyn(&[3, 4]).f(), |ix| {
        Complex64::new(ix[0] as f64, ix[1] as f64)
    });
    let fortran_str =
        ArrayD::from_shape_fn(IxDyn(&[2, 3]).f(), |ix| format!("r{}c{}", ix[0], ix[1]));

    for order in [ByteOrder::BigEndian, ByteOrder::LittleEndian] {
        let mut w = AipsIo::new_write_only_with_order(Cursor::new(Vec::<u8>::new()), order);
        w.putstart("Chunked", 1).unwrap();
        w.put_bool_slice(&big_bools, true).unwrap();
        w.put_complex64_slice(&big_complex, true).unwrap();
        w.put_string(&big_string).unwrap();
        w.put_value(&Value::Array(ArrayValue::Bool(fortran_bool.clone())))
            .unwrap();
        w.put_value(&Value::Array(ArrayValue::Complex64(fortran_c64.clone())))
            .unwrap();
        w.put_value(&Value::Array(ArrayValue::String(fortran_str.clone())))
            .unwrap();
        w.putend().unwrap();

        let bytes = w
            .into_inner_typed::<Cursor<Vec<u8>>>()
            .unwrap()
            .into_inner();
        let mut r = AipsIo::new_read_only_with_order(Cursor::new(bytes), order);
        assert_eq!(r.getstart("Chunked").unwrap(), 1);
        assert_eq!(r.getnew_bool().unwrap(), big_bools);
        assert_eq!(r.getnew_complex64().unwrap(), big_complex);
        assert_eq!(r.get_string().unwrap(), big_string);
        assert_eq!(
            r.get_value().unwrap(),
            Value::Array(ArrayValue::Bool(fortran_bool.clone()))
        );
        assert_eq!(
            r.get_value().unwrap(),
            Value::Array(ArrayValue::Complex64(fortran_c64.clone()))
        );
        assert_eq!(
            r.get_value().unwrap(),
            Value::Array(ArrayValue::String(fortran_str.clone()))
        );
        r.getend().unwrap();
    }
}

fn temp_file(name: &str) -> PathBuf {
    let mut path = std::env::temp_dir();
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(0);
    path.push(format!("casa-rs-{name}.{}.{}", std::process::id(), nanos));
    path
}
