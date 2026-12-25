// SPDX-License-Identifier: LGPL-3.0-or-later
#![cfg(feature = "cpp-interop-tests")]

#[path = "tables_cross_matrix_support/mod.rs"]
mod fixtures;

#[path = "standard_stman_index_laws/mod.rs"]
mod index_laws;

use casa_core::{ArrayValue, PrimitiveType, RecordField, RecordValue, ScalarValue, Value};
use casa_tables::{ColumnSchema, DataManagerKind, EndianFormat, Table, TableOptions, TableSchema};
use casa_test_support::table_element_arrays::{
    ElementStorage, element_arrays_fixture, save_generated_element_arrays,
};
use casa_test_support::table_interop::{TableFixture, read_and_verify};
use casa_test_support::{CppTableFixture, TableOracle};
use std::path::Path;

#[test]
fn ssm_scalar_primitives_cross_matrix() {
    fixtures::scalar_primitives(CppTableFixture::SsmScalarPrimitives)
        .check_all_orders(DataManagerKind::StandardStMan);
}

#[test]
fn ssm_fixed_array_cross_matrix() {
    fixtures::arrays::fixed_array(CppTableFixture::SsmFixedArray)
        .check_all_orders(DataManagerKind::StandardStMan);
}

#[test]
fn ssm_keywords_cross_matrix() {
    fixtures::keywords(CppTableFixture::SsmKeywords)
        .check_all_orders(DataManagerKind::StandardStMan);
}

#[test]
fn ssm_all_numeric_scalars_cross_matrix() {
    fixtures::all_numeric_scalars(Some(CppTableFixture::SsmAllNumericScalars))
        .check_all_orders(DataManagerKind::StandardStMan);
}

#[test]
fn ssm_complex_scalars_cross_matrix() {
    fixtures::complex_scalars(CppTableFixture::SsmComplexScalars)
        .check_all_orders(DataManagerKind::StandardStMan);
}

#[test]
fn ssm_typed_arrays_cross_matrix() {
    fixtures::typed_arrays(CppTableFixture::SsmTypedArrays)
        .check_all_orders(DataManagerKind::StandardStMan);
}

#[test]
fn ssm_column_keywords_cross_matrix() {
    fixtures::column_keywords(None).check_all_orders(DataManagerKind::StandardStMan);
}

#[test]
fn ssm_unsigned_arrays_cross_matrix() {
    fixtures::unsigned_arrays(CppTableFixture::SsmUnsignedArrays)
        .check_default_order(DataManagerKind::StandardStMan);
}

#[test]
fn ssm_string_array_cross_matrix() {
    fixtures::string_array(CppTableFixture::SsmStringArray)
        .check_default_order(DataManagerKind::StandardStMan);
}

// --- Strings longer than a string bucket ---

/// About `bytes` bytes of text, a run of one- and two-byte characters
/// starting at character `seed`; the C++ fixture's `text`.
fn text(bytes: usize, seed: usize) -> String {
    let characters = ['a', 'é', 'b', 'ç', 'c', '-', 'ü', 'd'];
    let mut text = String::with_capacity(bytes + 2);
    let mut index = seed;
    while text.len() < bytes {
        text.push(characters[index % characters.len()]);
        index += 1;
    }
    text
}

/// A scalar string, a fixed `String[3]` and a variable string vector whose
/// strings reach 100 kB: casa-rs's 32 KiB buckets and casacore's smaller
/// default ones both continue them in linked buckets, splitting
/// two-byte characters.
fn ssm_long_strings_fixture() -> TableFixture {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("NAME", PrimitiveType::String),
        fixtures::arrays::direct("FIXED", PrimitiveType::String, &[3]),
        ColumnSchema::array_variable("VARIABLE", PrimitiveType::String, Some(1)),
    ])
    .expect("schema");
    let strings = |values: Vec<String>| {
        let count = values.len();
        Value::Array(ArrayValue::String(
            ndarray::Array::from_shape_vec(ndarray::IxDyn(&[count]), values).unwrap(),
        ))
    };
    let row = |name: String, fixed: Vec<String>, variable: Vec<String>| {
        RecordValue::new(vec![
            RecordField::new("NAME", Value::Scalar(ScalarValue::String(name))),
            RecordField::new("FIXED", strings(fixed)),
            RecordField::new("VARIABLE", strings(variable)),
        ])
    };
    let rows = vec![
        row(
            text(100_000, 0),
            vec![text(70_000, 1), "x".to_string(), text(40_000, 2)],
            vec![text(33_000, 3), text(5, 4)],
        ),
        row(
            "short".to_string(),
            vec![String::new(), String::new(), String::new()],
            vec!["a".to_string()],
        ),
        row(
            text(32_800, 5),
            vec!["fixed".to_string(), text(32_769, 6), String::new()],
            vec![text(65_536, 7), String::new(), text(1_000, 8)],
        ),
    ];

    TableFixture {
        schema,
        rows,
        table_keywords: RecordValue::default(),
        column_keywords: vec![],
        cpp_fixture: Some(CppTableFixture::SsmLongStrings),
        tile_shape: None,
        column_bindings: Vec::new(),
    }
}

#[test]
fn ssm_long_strings_cross_matrix() {
    ssm_long_strings_fixture().check_all_orders(DataManagerKind::StandardStMan);
}

/// Bytes of a StandardStMan bucket of casa-rs's long-string table, and of
/// the file header before the buckets.
const SSM_BUCKET_BYTES: usize = 32_768;
const SSM_HEADER_BYTES: usize = 512;

/// The long-string rows after [`TableOracle::update_ssm_long_strings`].
fn updated_long_string_rows() -> Vec<RecordValue> {
    let strings = |values: Vec<String>| {
        let count = values.len();
        Value::Array(ArrayValue::String(
            ndarray::Array::from_shape_vec(ndarray::IxDyn(&[count]), values).unwrap(),
        ))
    };
    let row = |name: String, fixed: Vec<String>, variable: Vec<String>| {
        RecordValue::new(vec![
            RecordField::new("NAME", Value::Scalar(ScalarValue::String(name))),
            RecordField::new("FIXED", strings(fixed)),
            RecordField::new("VARIABLE", strings(variable)),
        ])
    };
    vec![
        row(
            "n".repeat(1_700),
            vec!["f".repeat(13), "g".repeat(111), "h".repeat(25)],
            vec![text(33_000, 3), text(5, 4)],
        ),
        row(
            "short".to_string(),
            vec![String::new(), String::new(), String::new()],
            vec!["a".to_string()],
        ),
        row(
            text(32_800, 5),
            vec!["fixed".to_string(), text(32_769, 6), String::new()],
            vec!["v".repeat(250_000), "w".repeat(20)],
        ),
        row(
            "m".repeat(50_000),
            vec!["p".to_string(), "q".to_string(), "r".to_string()],
            vec!["s".to_string()],
        ),
    ]
}

/// Check that the string buckets of the StandardStMan files of the tables
/// at `ours` and `theirs`, the buckets after their one data bucket up to
/// the last string bucket, hold the same header and the same bytes in use.
/// casacore's unused bytes are not compared: `SSMStringHandler` copies its
/// whole working buffer into each bucket, so a new bucket's unused bytes
/// hold what the one before it held there.
fn assert_same_string_buckets(ours: &Path, theirs: &Path, last_string_bucket: usize, what: &str) {
    let read = |path: &Path| std::fs::read(path.join("table.f0")).expect("the SSM file");
    let (ours, theirs) = (read(ours), read(theirs));
    for bucket in 1..=last_string_bucket {
        let start = SSM_HEADER_BYTES + bucket * SSM_BUCKET_BYTES;
        let used = i32::from_be_bytes(ours[start + 4..start + 8].try_into().expect("four bytes"));
        let range = start..start + 16 + usize::try_from(used).expect("a used length");
        if let Some(at) = ours[range.clone()]
            .iter()
            .zip(&theirs[range])
            .position(|(our, their)| our != their)
        {
            let near = start + at.saturating_sub(at % 4)..start + at.saturating_sub(at % 4) + 16;
            panic!(
                "{what}: string bucket {bucket} differs from casacore's at byte {at}: \
                 {:02x?} against {:02x?}",
                &ours[near.clone()],
                &theirs[near]
            );
        }
    }
}

/// casacore updates a table of long strings casa-rs wrote as it updates its
/// own. Written column by column in buckets of 32 KiB, casacore lays the
/// strings out in the same string buckets as casa-rs, byte for byte:
/// placement, links, used and deleted counts. casacore then shrinks a
/// scalar and a fixed array that span several buckets, grows a variable
/// array into the buckets that frees and appends a long scalar, in each
/// table. Its account of the buckets (total, free, first free, the last
/// string bucket and where the index lies) is the same for both, as written
/// and as updated, and both libraries read every cell of both.
#[test]
fn ssm_long_strings_update_in_casacore_as_casacores_own() {
    if !casa_test_support::casacore_oracle_available() {
        return;
    }
    let fixture = ssm_long_strings_fixture();
    let updated = TableFixture {
        rows: updated_long_string_rows(),
        cpp_fixture: None,
        ..fixture.clone()
    };
    for endian in [EndianFormat::BigEndian, EndianFormat::LittleEndian] {
        let directory = tempfile::tempdir().expect("directory");
        let ours = directory.path().join("casa-rs");
        let theirs = directory.path().join("casacore");
        let mut table = Table::with_schema(fixture.schema.clone());
        for row in &fixture.rows {
            table.add_row(row.clone()).expect("row");
        }
        table
            .save(
                TableOptions::new(&ours)
                    .with_data_manager(DataManagerKind::StandardStMan)
                    .with_endian_format(endian),
            )
            .expect("save");
        TableOracle::write_ssm_long_strings_by_column(&theirs, endian == EndianFormat::BigEndian)
            .expect("casacore writes the rows");

        let statistics = |path: &Path| TableOracle::ssm_statistics(path).expect("statistics");
        let written = statistics(&ours);
        println!("{endian:?} as written: {written:?}");
        assert_eq!(written, statistics(&theirs), "{endian:?}: as written");
        assert_eq!(written.free_buckets, 0, "{endian:?}: as written");
        // The small index starts after its chain header, which names no
        // next bucket twice.
        assert_eq!(written.index_bucket_offset, 8, "{endian:?}: as written");
        index_laws::assert_chain(&ours, &written);
        assert_same_string_buckets(
            &ours,
            &theirs,
            written.last_string_bucket as usize,
            &format!("{endian:?}"),
        );
        let chain = |path: &Path| {
            let file = std::fs::read(path.join("table.f0")).expect("the SSM file");
            let start = SSM_HEADER_BYTES + written.first_index_bucket as usize * SSM_BUCKET_BYTES;
            file[start..start + 8].to_vec()
        };
        assert_eq!(chain(&ours), chain(&theirs), "{endian:?}: index chain");

        for path in [&ours, &theirs] {
            TableOracle::update_ssm_long_strings(path).expect("casacore updates and reads");
        }
        let rewritten = statistics(&ours);
        println!("{endian:?} as updated: {rewritten:?}");
        assert_eq!(rewritten, statistics(&theirs), "{endian:?}: as updated");
        assert_eq!(
            rewritten.index_bucket_offset,
            (8 + (SSM_BUCKET_BYTES - 8) / 2) as i64
        );
        // casacore rewrote the index into the other half of its bucket.
        assert_eq!(
            rewritten.first_index_bucket, written.first_index_bucket,
            "{endian:?}: the index moved"
        );
        // The new strings, over 300,000 bytes, need at least nine buckets
        // beyond the room the last one had; the file grew by fewer, so
        // casacore reused the buckets the shrinking freed.
        assert!(
            rewritten.buckets < written.buckets + 9,
            "{endian:?}: no buckets reused"
        );
        for path in [&ours, &theirs] {
            index_laws::assert_chain(path, &rewritten);
            read_and_verify(&updated, path)
                .unwrap_or_else(|error| panic!("{endian:?} {}: {error}", path.display()));
        }
        let mut twice = updated.clone();
        twice
            .rows
            .push(twice.rows.last().expect("last row").clone());
        for path in [&ours, &theirs] {
            TableOracle::rewrite_ssm_long_strings_index(path).expect("casacore rewrites the index");
            let rewritten_again = statistics(path);
            assert_eq!(
                rewritten_again.first_index_bucket,
                written.first_index_bucket
            );
            assert_eq!(
                rewritten_again.index_bucket_offset, 8,
                "{endian:?}: rewritten twice"
            );
            index_laws::assert_chain(path, &rewritten_again);
            read_and_verify(&twice, path)
                .unwrap_or_else(|error| panic!("{endian:?} {}: {error}", path.display()));
        }
    }
}

#[test]
fn ssm_complex64_2d_array_cross_matrix() {
    fixtures::complex64_2d_array(CppTableFixture::SsmComplex64Array2D)
        .check_default_order(DataManagerKind::StandardStMan);
}

// --- Every element type in arrays stored directly, indirectly and by shape ---

/// The storages of the every-type StandardStMan fixture: fixed-shape arrays
/// in the buckets and in `table.f0i`, and variable-shape arrays, defined in
/// every row and not. casa-rs once read an undefined variable-shape cell as
/// a placeholder array (#852, undefined indirect cells).
const SSM_ELEMENT_STORAGES: [ElementStorage; 4] = [
    ElementStorage::Direct,
    ElementStorage::Indirect,
    ElementStorage::Variable,
    ElementStorage::Undefined,
];

fn ssm_element_arrays_fixture() -> TableFixture {
    element_arrays_fixture(&SSM_ELEMENT_STORAGES, CppTableFixture::SsmElementArrays)
}

#[test]
fn ssm_element_arrays_cross_matrix() {
    ssm_element_arrays_fixture().check_all_orders(DataManagerKind::StandardStMan);
}

/// The every-type table saved from generated array columns, per-row
/// closures or runs, which StandardStMan writes from its column sources,
/// reads in casacore as it does from row records.
#[test]
fn ssm_element_arrays_generated_save_reads_in_cpp() {
    if !casa_test_support::casacore_oracle_available() {
        eprintln!("skipping: C++ backend unavailable");
        return;
    }
    let dir = tempfile::tempdir().expect("tempdir");
    for endian in [EndianFormat::BigEndian, EndianFormat::LittleEndian] {
        for runs in [false, true] {
            let path = dir.path().join(format!("{endian:?}-runs-{runs}"));
            save_generated_element_arrays(
                &path,
                &SSM_ELEMENT_STORAGES,
                DataManagerKind::StandardStMan,
                endian,
                runs,
            )
            .expect("save generated");
            if let Err(error) = TableOracle::table_verify(CppTableFixture::SsmElementArrays, &path)
            {
                panic!("{endian:?}, runs {runs}: C++ verify failed: {error}");
            }
        }
    }
}

#[test]
fn mutation_add_column_ssm() {
    fixtures::check_add_column(DataManagerKind::StandardStMan);
}

#[test]
fn mutation_remove_column_ssm() {
    fixtures::check_remove_column(DataManagerKind::StandardStMan);
}

#[test]
fn mutation_remove_rows_ssm() {
    fixtures::check_remove_rows(DataManagerKind::StandardStMan);
}
