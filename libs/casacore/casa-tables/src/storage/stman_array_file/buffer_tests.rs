// SPDX-License-Identifier: LGPL-3.0-or-later
//! Buffer cursor, byte compatibility and recovery regressions.

use super::*;
use tempfile::TempDir;

#[test]
fn fixed_cells_keep_read_ahead_across_interleaved_records() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("gains.arr");
    let mut writer = StManArrayFileWriter::create(&path, false, 0).unwrap();
    let mut write = |values| {
        writer
            .write_array(
                &Value::Array(ArrayValue::from_f32_vec(values)),
                CasacoreDataType::TpFloat,
            )
            .unwrap()
    };
    let first = write(vec![1.5, -2.0]);
    write(vec![3.0; 4]);
    let next = write(vec![4.0, 0.5]);
    // Extend the file beyond read-ahead so a refill moves the file position.
    write(vec![0.0; 16384]);
    writer.finish().unwrap();
    drop(writer);

    let mut reader = StManArrayFileReader::open(&path, false).unwrap();
    let buffered_end = reader.file.get_mut().stream_position().unwrap();
    let mut shape = Vec::new();
    let mut values = Vec::<f32>::new();
    for offset in [first, next, first] {
        assert!(
            reader
                .append_fixed_shape(offset, &[2], &mut shape, &mut values)
                .unwrap()
        );
        assert_eq!(
            reader.file.get_mut().stream_position().unwrap(),
            buffered_end
        );
    }
    assert_eq!(values, [1.5, -2.0, 4.0, 0.5, 1.5, -2.0]);
}

#[test]
fn shape_scans_reuse_buffered_headers_in_both_directions() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("shapes.arr");
    let mut writer = StManArrayFileWriter::create(&path, false, 0).unwrap();
    let mut write = |len| {
        let value = Value::Array(ArrayValue::from_f32_vec(vec![1.; len]));
        writer
            .write_array(&value, CasacoreDataType::TpFloat)
            .unwrap()
    };
    let first = write(4);
    let second = write(16384);
    let last = write(2);
    writer.finish().unwrap();
    drop(writer);

    let mut reader = StManArrayFileReader::open(&path, false).unwrap();
    let buffered_end = reader.file.get_mut().stream_position().unwrap();
    for (offset, len) in [(first, 4), (second, 16384), (first, 4)] {
        assert_eq!(reader.read_shape_in_scan(offset).unwrap(), Some(vec![len]));
        assert_eq!(
            reader.file.get_mut().stream_position().unwrap(),
            buffered_end
        );
    }
    assert_eq!(reader.read_shape_in_scan(last).unwrap(), Some(vec![2]));
}

#[test]
fn first_append_to_an_unpadded_empty_array_file_starts_at_offset_16() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("table.f0i");
    // Little-endian StandardStMan, version zero and logical EOF 16.
    std::fs::write(&path, [0, 0, 0, 0, 16, 0, 0, 0, 0, 0, 0, 0]).unwrap();
    let value = Value::Array(ArrayValue::from_i32_vec(vec![7, 8]));
    let mut writer = StManArrayFileWriter::open_append(&path, false).unwrap();
    let offset = writer.write_array(&value, CasacoreDataType::TpInt).unwrap();
    assert_eq!(offset, 16);
    writer.finish().unwrap();
    drop(writer);
    let mut reader = StManArrayFileReader::open(&path, false).unwrap();
    assert_eq!(
        reader
            .read_array_at(offset, CasacoreDataType::TpInt)
            .unwrap(),
        Some(value)
    );
}

#[test]
fn array_file_open_rejects_incomplete_length_and_missing_nonempty_header_bytes() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("table.f0i");
    let header = [0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 32];
    for bytes in [&header[..11], &header[..]] {
        std::fs::write(&path, bytes).unwrap();
        assert!(StManArrayFileReader::open(&path, true).is_err());
        assert!(StManArrayFileWriter::open_append(&path, true).is_err());
    }
}

#[test]
fn empty_string_records_keep_buffers_and_canonical_offsets() {
    for big_endian in [false, true] {
        for version in [0, 1] {
            let root = TempDir::new().unwrap();
            let path = root.path().join("empty-strings.arr");
            let text = Value::Array(ArrayValue::from_string_vec(vec![String::new()]));
            let number = Value::Array(ArrayValue::from_f32_vec(vec![2.]));
            let mut writer = StManArrayFileWriter::create(&path, big_endian, version).unwrap();
            let first = writer
                .write_array(&text, CasacoreDataType::TpString)
                .unwrap();
            // A stream-position query/seek would have flushed this buffer.
            assert!(!writer.file.buffer().is_empty());
            assert_eq!(
                writer.sequential_end,
                Some(if version == 0 { 28 } else { 32 })
            );
            let second = writer
                .write_array(&number, CasacoreDataType::TpFloat)
                .unwrap();
            assert_eq!((first, second), (16, 32));
            writer.finish().unwrap();
            drop(writer);
            let mut reader = StManArrayFileReader::open(&path, big_endian).unwrap();
            assert_eq!(
                reader
                    .read_array_at(first, CasacoreDataType::TpString)
                    .unwrap(),
                Some(text)
            );
            assert_eq!(reader.pos, if version == 0 { 28 } else { 32 });
            assert!(!reader.file.buffer().is_empty());
            assert_eq!(
                reader
                    .read_array_at(second, CasacoreDataType::TpFloat)
                    .unwrap(),
                Some(number)
            );
            // In v0 the four padding bytes can contain a separately stored
            // zero-length string. Its length word advances the cursor even
            // though the resulting string is empty.
            if version == 0 {
                let mut file = OpenOptions::new().write(true).open(&path).unwrap();
                file.seek(SeekFrom::Start(24)).unwrap();
                write_u32(
                    &mut file,
                    28,
                    if big_endian {
                        ArrayFileByteOrder::Big
                    } else {
                        ArrayFileByteOrder::Little
                    },
                )
                .unwrap();
                drop(file);
                let mut reader = StManArrayFileReader::open(&path, big_endian).unwrap();
                reader
                    .read_array_at(first, CasacoreDataType::TpString)
                    .unwrap();
                assert_eq!(reader.pos, 32);
                assert_eq!(
                    reader
                        .read_array_at(second, CasacoreDataType::TpFloat)
                        .unwrap(),
                    Some(Value::Array(ArrayValue::from_f32_vec(vec![2.])))
                );
            }
        }
    }
}

#[test]
fn malformed_shape_does_not_poison_the_next_aligned_read() {
    for big_endian in [false, true] {
        for version in [0, 1] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("recover.arr");
            let value = Value::Array(ArrayValue::from_bool_vec(vec![true]));
            let mut writer = StManArrayFileWriter::create(&path, big_endian, version).unwrap();
            let first = writer
                .write_array(&value, CasacoreDataType::TpBool)
                .unwrap();
            let second = writer
                .write_array(&value, CasacoreDataType::TpBool)
                .unwrap();
            writer.finish().unwrap();
            drop(writer);
            let bo = if big_endian {
                ArrayFileByteOrder::Big
            } else {
                ArrayFileByteOrder::Little
            };
            let mut file = OpenOptions::new().write(true).open(&path).unwrap();
            file.seek(SeekFrom::Start(64)).unwrap();
            if version > 0 {
                write_u32(&mut file, 1, bo).unwrap();
            }
            write_u32(&mut file, 1, bo).unwrap();
            write_i32(&mut file, -1, bo).unwrap();
            let mut reader = StManArrayFileReader::open(&path, big_endian).unwrap();
            assert_eq!(
                reader
                    .read_array_at(first, CasacoreDataType::TpBool)
                    .unwrap(),
                Some(value.clone())
            );
            assert!(reader.read_shape_at(64).is_err());
            assert_eq!(
                reader
                    .read_array_at(second, CasacoreDataType::TpBool)
                    .unwrap(),
                Some(value)
            );
        }
    }
}

#[test]
fn truncated_payload_does_not_poison_the_next_aligned_read() {
    for big_endian in [false, true] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("payload.arr");
        let value = Value::Array(ArrayValue::from_bool_vec(vec![true, false]));
        let mut writer = StManArrayFileWriter::create(&path, big_endian, 1).unwrap();
        let first = writer
            .write_array(&value, CasacoreDataType::TpBool)
            .unwrap();
        let second = writer
            .write_array(&value, CasacoreDataType::TpBool)
            .unwrap();
        writer.finish().unwrap();
        drop(writer);
        let mut reader = StManArrayFileReader::open(&path, big_endian).unwrap();
        // A corrupted dtype requests more payload than this file contains.
        assert!(
            reader
                .read_array_at(first, CasacoreDataType::TpDComplex)
                .is_err()
        );
        assert_eq!(
            reader
                .read_array_at(second, CasacoreDataType::TpBool)
                .unwrap(),
            Some(value)
        );
    }
}

#[test]
fn reopening_after_string_payload_appends_without_overwriting_existing_records() {
    for big_endian in [false, true] {
        for version in [0, 1] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("append.arr");
            let text = Value::Array(ArrayValue::from_string_vec(vec![
                "alpha".into(),
                String::new(),
            ]));
            let number = Value::Array(ArrayValue::from_f64_vec(vec![3.]));
            let mut writer = StManArrayFileWriter::create(&path, big_endian, version).unwrap();
            let first = writer
                .write_array(&text, CasacoreDataType::TpString)
                .unwrap();
            writer.finish().unwrap();
            drop(writer);
            let mut writer = StManArrayFileWriter::open_append(&path, big_endian).unwrap();
            let second = writer
                .write_array(&number, CasacoreDataType::TpDouble)
                .unwrap();
            writer.finish().unwrap();
            drop(writer);
            let mut reader = StManArrayFileReader::open(&path, big_endian).unwrap();
            assert_eq!(
                reader
                    .read_array_at(first, CasacoreDataType::TpString)
                    .unwrap(),
                Some(text)
            );
            assert_eq!(
                reader
                    .read_array_at(second, CasacoreDataType::TpDouble)
                    .unwrap(),
                Some(number)
            );
        }
    }
}

#[test]
fn aligned_numeric_records_keep_canonical_bytes_across_header_flush() {
    // Canonical v0 records at 16, 32 and 48: one float, three packed
    // booleans, one double. Padding is zero, as in a newly extended file.
    for (big_endian, hex) in [
        (
            false,
            "00000000 4000000000000000 00000000 01000000 01000000 00000040 00000000 01000000 03000000 05 00000000000000 01000000 01000000 0000000000000840",
        ),
        (
            true,
            "00000000 0000000000000040 00000000 00000001 00000001 40000000 00000000 00000001 00000003 05 00000000000000 00000001 00000001 4008000000000000",
        ),
    ] {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("canonical.arr");
        let values = [
            (
                Value::Array(ArrayValue::from_f32_vec(vec![2.])),
                CasacoreDataType::TpFloat,
            ),
            (
                Value::Array(ArrayValue::from_bool_vec(vec![true, false, true])),
                CasacoreDataType::TpBool,
            ),
            (
                Value::Array(ArrayValue::from_f64_vec(vec![3.])),
                CasacoreDataType::TpDouble,
            ),
        ];
        let mut writer = StManArrayFileWriter::create(&path, big_endian, 0).unwrap();
        for (index, (value, dtype)) in values.iter().enumerate() {
            assert_eq!(
                writer.write_array(value, *dtype).unwrap(),
                [16, 32, 48][index]
            );
            if index == 0 {
                writer.finish().unwrap();
            }
        }
        writer.finish().unwrap();
        let expected = hex
            .split_whitespace()
            .flat_map(|word| {
                word.as_bytes()
                    .chunks(2)
                    .map(|pair| u8::from_str_radix(std::str::from_utf8(pair).unwrap(), 16).unwrap())
            })
            .collect::<Vec<_>>();
        assert_eq!(std::fs::read(&path).unwrap(), expected);
        let mut reader = StManArrayFileReader::open(&path, big_endian).unwrap();
        for ((value, dtype), offset) in values.iter().zip([16, 32, 48]) {
            assert_eq!(
                reader.read_array_at(offset, *dtype).unwrap().as_ref(),
                Some(value)
            );
        }
    }
}

#[test]
fn buffered_alignment_preserves_string_indirection_and_refcount_versions() {
    for big_endian in [false, true] {
        for version in [0, 1] {
            let dir = TempDir::new().unwrap();
            let path = dir.path().join("mixed.arr");
            let values = [
                (
                    Value::Array(ArrayValue::from_f32_vec(vec![2.5])),
                    CasacoreDataType::TpFloat,
                ),
                (
                    Value::Array(ArrayValue::from_string_vec(vec![
                        String::new(),
                        "alpha".into(),
                    ])),
                    CasacoreDataType::TpString,
                ),
                (
                    Value::Array(ArrayValue::from_complex32_vec(vec![
                        casa_core::Complex32::new(2., 3.),
                    ])),
                    CasacoreDataType::TpComplex,
                ),
                (
                    Value::Array(ArrayValue::from_bool_vec(vec![true, false, true])),
                    CasacoreDataType::TpBool,
                ),
            ];
            let mut writer = StManArrayFileWriter::create(&path, big_endian, version).unwrap();
            let offsets = values
                .iter()
                .map(|(value, dtype)| writer.write_array(value, *dtype).unwrap())
                .collect::<Vec<_>>();
            writer.finish().unwrap();
            let mut reader = StManArrayFileReader::open(&path, big_endian).unwrap();
            for ((value, dtype), offset) in values.iter().zip(offsets) {
                assert_eq!(
                    reader.read_array_at(offset, *dtype).unwrap().as_ref(),
                    Some(value)
                );
            }
        }
    }
}

#[test]
fn string_offsets_and_bodies_stay_in_one_buffer_in_column_order() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("strings.arr");
    let mut writer = StManArrayFileWriter::create(&path, false, 0).unwrap();
    let strings = ndarray::arr2(&[["ab", ""], ["µ", "z"]]).mapv(str::to_owned);
    let value = ArrayValue::String(strings.into_dyn());
    writer
        .write_array_value(&value, CasacoreDataType::TpString)
        .unwrap();

    // The v0 header and shape take 28 bytes, followed by four u32 offsets.
    assert_eq!(writer.file.buffer().len(), 61);
    writer.finish().unwrap();
    let data = std::fs::read(&path).unwrap();
    assert_eq!(
        &data[28..],
        &[
            44, 0, 0, 0, 50, 0, 0, 0, 0, 0, 0, 0, 56, 0, 0, 0, 2, 0, 0, 0, b'a', b'b', 2, 0, 0, 0,
            0xc2, 0xb5, 1, 0, 0, 0, b'z',
        ]
    );
}

#[test]
fn string_offset_above_u32_is_refused_before_it_can_wrap_to_empty() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("strings.arr");
    let mut writer = StManArrayFileWriter::create(&path, false, 1).unwrap();
    // Supply the logical start of the string body without a 4 GiB fixture.
    writer.file_length = i64::from(u32::MAX) + 1;
    let text = ArrayValue::from_string_vec(vec!["value".into()]);
    assert!(matches!(
        writer.write_typed_data(&text, CasacoreDataType::TpString),
        Err(StorageError::FormatMismatch(_))
    ));
}

#[test]
fn reading_adjacent_and_reused_string_bodies_preserves_read_ahead() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("bodies.arr");
    let mut writer = StManArrayFileWriter::create(&path, false, 0).unwrap();
    let strings = ArrayValue::from_string_vec(vec!["a".into(), "bc".into(), "".into(), "d".into()]);
    let first = writer
        .write_array_value(&strings, CasacoreDataType::TpString)
        .unwrap();
    let next = Value::Array(ArrayValue::from_i32_vec(vec![123; 8192]));
    let second = writer.write_array(&next, CasacoreDataType::TpInt).unwrap();
    writer.finish().unwrap();
    drop(writer);

    // Reuse the first body in slot three. The last slot still points past
    // the second body, so the reader has to move both backwards and forwards.
    let mut file = OpenOptions::new().write(true).open(&path).unwrap();
    file.seek(SeekFrom::Start(32)).unwrap();
    file.write_all(&40u32.to_le_bytes()).unwrap();
    drop(file);
    let mut reader = StManArrayFileReader::open(&path, false).unwrap();
    let buffered = reader.file.buffer().len();
    assert_eq!(
        reader
            .read_array_at(first, CasacoreDataType::TpString)
            .unwrap(),
        Some(Value::Array(ArrayValue::from_string_vec(vec![
            "a".into(),
            "bc".into(),
            "a".into(),
            "d".into()
        ])))
    );
    // The first record occupies bytes 16..56, entirely in the initial buffer.
    assert_eq!(reader.file.buffer().len() + 40, buffered);
    assert_eq!(
        reader
            .read_array_at(second, CasacoreDataType::TpInt)
            .unwrap(),
        Some(next)
    );
}
