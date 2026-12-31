// SPDX-License-Identifier: LGPL-3.0-or-later
//! Regression tests for #3056: nested `RefTable` physical row identities and
//! bounded block-grouped row-map resolution.

use std::fs;
use std::path::Path;

use casa_aipsio::AipsIo;
use casa_core::{PrimitiveType, RecordField, RecordValue, ScalarValue, Value};

use crate::schema::{ColumnSchema, TableSchema};
use crate::storage::table_control::{
    TableDatResult, read_selected_ref_rows, read_table_dat_dispatch, write_ref_table_dat,
};
use crate::table::{DataManagerKind, EndianFormat, Table, TableOptions};
use crate::{LockMode, LockOptions};

fn nine_row_ssm_table() -> Table {
    let schema = TableSchema::new(vec![
        ColumnSchema::scalar("LEVEL", PrimitiveType::Int32),
        ColumnSchema::scalar("TIME", PrimitiveType::Float64),
    ])
    .unwrap();
    let mut table = Table::with_schema(schema);
    for i in 0..9 {
        table
            .add_row(RecordValue::new(vec![
                RecordField::new("LEVEL", Value::Scalar(ScalarValue::Int32(i))),
                RecordField::new(
                    "TIME",
                    Value::Scalar(ScalarValue::Float64(100.0 + i as f64)),
                ),
            ]))
            .unwrap();
    }
    table
}

fn stored_parent(ref_table: &Path) -> String {
    match read_table_dat_dispatch(&ref_table.join("table.dat")).unwrap() {
        TableDatResult::Ref(dat) => dat.parent_relative_path,
        _ => panic!("{} is not a RefTable", ref_table.display()),
    }
}

fn save_ssm_rows(path: &Path, count: usize) {
    let schema = TableSchema::new(vec![ColumnSchema::scalar("ID", PrimitiveType::Int32)]).unwrap();
    let mut table = Table::with_schema(schema);
    for i in 0..count {
        table
            .add_row(RecordValue::new(vec![RecordField::new(
                "ID",
                Value::Scalar(ScalarValue::Int32(i as i32)),
            )]))
            .unwrap();
    }
    table
        .save(TableOptions::new(path).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
}

#[test]
fn issue_3056_three_level_nested_repro_and_retired_intermediates() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root.tbl");
    let intermediates = dir.path().join("intermediates");
    let t1 = intermediates.join("t1.tbl");
    let t2 = intermediates.join("t2.tbl");
    let stage = dir.path().join("stage.tbl");
    let t3 = dir.path().join("t3.tbl");

    nine_row_ssm_table()
        .save(TableOptions::new(&root).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();

    Table::open(TableOptions::new(&root))
        .unwrap()
        .select_rows(&[6, 1, 4, 1, 8])
        .unwrap()
        .save(TableOptions::new(&t1))
        .unwrap();
    Table::open(TableOptions::new(&t1))
        .unwrap()
        .select_rows(&[3, 0, 2, 1, 0, 4])
        .unwrap()
        .save(TableOptions::new(&t2))
        .unwrap();

    let view2 = Table::open(TableOptions::new(&t2)).unwrap();
    view2
        .select_rows(&[4, 0, 2, 1, 3, 5])
        .unwrap()
        .save_for_destination(TableOptions::new(&stage), &t3)
        .unwrap();
    fs::rename(&stage, &t3).unwrap();
    drop(view2);
    // Retire both intermediate reference tables; t3 must remain self-sufficient.
    fs::remove_dir_all(&intermediates).unwrap();

    let reopened = Table::open(TableOptions::new(&t3)).unwrap();
    let expected = [6, 1, 4, 6, 1, 8];
    assert_eq!(
        reopened.root_row_numbers().unwrap(),
        expected.map(|v| v as u64)
    );
    assert_eq!(stored_parent(&t3), "./root.tbl");
    let levels = reopened.column_accessor("LEVEL").unwrap();
    let times = reopened.column_accessor("TIME").unwrap();
    for (row, &phys) in expected.iter().enumerate() {
        assert_eq!(levels.scalar_cell(row).unwrap(), &ScalarValue::Int32(phys));
        assert_eq!(
            times.scalar_cell(row).unwrap(),
            &ScalarValue::Float64(100.0 + phys as f64)
        );
    }
}

#[test]
fn issue_3056_preserves_duplicates_projections_aliases_and_empty_selection() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root.tbl");
    let alias = dir.path().join("alias.tbl");
    let t1 = dir.path().join("t1.tbl");
    let stage = dir.path().join("stage.tbl");
    let t2 = dir.path().join("t2.tbl");
    let empty_stage = dir.path().join("empty_stage.tbl");
    let empty_dest = dir.path().join("empty.tbl");

    nine_row_ssm_table()
        .save(TableOptions::new(&root).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    std::os::unix::fs::symlink(&root, &alias).unwrap();

    Table::open(TableOptions::new(&alias))
        .unwrap()
        .select_rows_and_columns(&[6, 1, 4, 1, 8], &["LEVEL".into()])
        .unwrap()
        .save(TableOptions::new(&t1))
        .unwrap();
    // Rename LEVEL -> LVL inside t1 to verify column alias preservation.
    let control = t1.join("table.dat");
    let TableDatResult::Ref(mut dat) = read_table_dat_dispatch(&control).unwrap() else {
        panic!("expected RefTable");
    };
    dat.column_names = vec!["LVL".into()];
    dat.column_name_map = vec![("LVL".into(), "LEVEL".into())];
    write_ref_table_dat(&control, &dat).unwrap();

    // Hold a concurrent permanent read lock on root while staging.
    let permanent = Table::open_with_lock(
        TableOptions::new(&root),
        LockOptions::new(LockMode::PermanentLocking).read_only(true),
    )
    .unwrap();

    let view1 = Table::open(TableOptions::new(&t1)).unwrap();
    view1
        .select_rows(&[3, 0, 2, 1, 0, 4])
        .unwrap()
        .save_for_destination(TableOptions::new(&stage), &t2)
        .unwrap();
    fs::rename(&stage, &t2).unwrap();

    view1
        .select_rows(&[])
        .unwrap()
        .save_for_destination(TableOptions::new(&empty_stage), &empty_dest)
        .unwrap();
    fs::rename(&empty_stage, &empty_dest).unwrap();
    drop(permanent);

    // Symlink alias is preserved in parent_relative_path.
    assert_eq!(stored_parent(&t2), "./alias.tbl");
    let reopened = Table::open(TableOptions::new(&t2)).unwrap();
    assert_eq!(reopened.root_row_numbers().unwrap(), [1, 6, 4, 1, 6, 8]);
    assert!(reopened.column_accessor("TIME").is_err());
    assert!(reopened.column_accessor("LEVEL").is_err());
    let lvls = reopened
        .column_accessor("LVL")
        .unwrap()
        .scalar_cells_owned_for_rows(&[0, 1, 2, 3, 4, 5])
        .unwrap();
    assert_eq!(
        lvls,
        [1, 6, 4, 1, 6, 8].map(|v| Some(ScalarValue::Int32(v)))
    );

    assert_eq!(stored_parent(&empty_dest), "./alias.tbl");
    let empty = Table::open(TableOptions::new(&empty_dest)).unwrap();
    assert_eq!(empty.row_count(), 0);
}

#[test]
fn issue_3056_save_relative_to_and_mutable_save_keep_immediate_parent() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root.tbl");
    let t1 = dir.path().join("t1.tbl");
    let rel = dir.path().join("rel.tbl");
    let editable = dir.path().join("editable.tbl");

    nine_row_ssm_table()
        .save(TableOptions::new(&root).with_data_manager(DataManagerKind::StandardStMan))
        .unwrap();
    Table::open(TableOptions::new(&root))
        .unwrap()
        .select_rows(&[6, 1, 4, 8])
        .unwrap()
        .save(TableOptions::new(&t1))
        .unwrap();

    let mut parent = Table::open(TableOptions::new(&t1)).unwrap();
    parent
        .select_rows(&[2, 0])
        .unwrap()
        .save_relative_to(TableOptions::new(&rel), &rel)
        .unwrap();
    parent
        .select_rows_mut(&[3, 1])
        .unwrap()
        .save(TableOptions::new(&editable))
        .unwrap();

    assert_eq!(stored_parent(&rel), "./t1.tbl");
    assert_eq!(stored_parent(&editable), "./t1.tbl");
}

#[test]
fn issue_3056_block_grouped_resolver_matches_ground_truth_across_modes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root.tbl");
    let total = 16_384usize;
    save_ssm_rows(&root, total);
    let perm: Vec<usize> = (0..total).map(|i| (7 * i + 2) % total).collect();

    for (tag, endian) in [
        ("be", EndianFormat::BigEndian),
        ("le", EndianFormat::LittleEndian),
    ] {
        let t1 = dir.path().join(format!("t1_{tag}.tbl"));
        Table::open(TableOptions::new(&root))
            .unwrap()
            .select_rows(&perm)
            .unwrap()
            .save(TableOptions::new(&t1).with_endian_format(endian))
            .unwrap();
        let reopened = Table::open(TableOptions::new(&t1)).unwrap();

        // Sparse stack window (<= 64 rows), including duplicates and tail rows.
        let sparse = [3, 0, 2, 1, 0, 4, total - 1, 8192, total - 1];
        let sparse_out = dir.path().join(format!("sparse_{tag}.tbl"));
        reopened
            .select_rows(&sparse)
            .unwrap()
            .save_for_destination(TableOptions::new(&sparse_out), &sparse_out)
            .unwrap();
        assert_eq!(
            Table::open(TableOptions::new(&sparse_out))
                .unwrap()
                .root_row_numbers()
                .unwrap(),
            sparse.iter().map(|&r| perm[r] as u64).collect::<Vec<_>>()
        );

        // Ordered dense (> 64 rows) with duplicates and gap larger than one 16 KiB block.
        let mut ordered: Vec<usize> = (0..100).map(|i| i * 2).collect();
        ordered.push(100);
        ordered.push(100);
        ordered.extend((total - 100..total).step_by(2));
        let ordered_out = dir.path().join(format!("ordered_{tag}.tbl"));
        reopened
            .select_rows(&ordered)
            .unwrap()
            .save_for_destination(TableOptions::new(&ordered_out), &ordered_out)
            .unwrap();
        assert_eq!(
            Table::open(TableOptions::new(&ordered_out))
                .unwrap()
                .root_row_numbers()
                .unwrap(),
            ordered.iter().map(|&r| perm[r] as u64).collect::<Vec<_>>()
        );

        // Unordered dense direct grouping with deterministic permutation and duplicates.
        let mut shuffled: Vec<usize> = (0..total).step_by(2).collect();
        let mut seed = 3056u64;
        for i in (1..shuffled.len()).rev() {
            seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
            let j = (seed >> 33) as usize % (i + 1);
            shuffled.swap(i, j);
        }
        shuffled.push(shuffled[0]);
        shuffled.push(total - 1);
        let shuffled_out = dir.path().join(format!("shuffled_{tag}.tbl"));
        reopened
            .select_rows(&shuffled)
            .unwrap()
            .save_for_destination(TableOptions::new(&shuffled_out), &shuffled_out)
            .unwrap();
        assert_eq!(
            Table::open(TableOptions::new(&shuffled_out))
                .unwrap()
                .root_row_numbers()
                .unwrap(),
            shuffled.iter().map(|&r| perm[r] as u64).collect::<Vec<_>>()
        );

        // Out-of-bounds row stays None on read_selected_ref_rows.
        let selected = read_selected_ref_rows(
            &t1.join("table.dat"),
            "ID",
            &[total + 5, 3, 0, total, total - 1, 3],
        )
        .unwrap()
        .unwrap();
        assert_eq!(
            selected.rows,
            vec![
                None,
                Some(perm[3]),
                Some(perm[0]),
                None,
                Some(perm[total - 1]),
                Some(perm[3])
            ]
        );
    }
}

#[test]
fn issue_3056_wide_v3_and_error_cases() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path().join("root.tbl");
    let wide = dir.path().join("wide.tbl");
    let out = dir.path().join("out.tbl");
    save_ssm_rows(&root, 128);
    fs::create_dir_all(&wide).unwrap();

    // Write a version-3 (u64 row_map) RefTable with big-endian entries.
    let parent_rows: Vec<u64> = (0..128).map(|i| (i * 5 + 3) % 128).collect();
    let dat_path = wide.join("table.dat");
    let mut io = AipsIo::open(&dat_path, casa_aipsio::AipsOpenOption::New).unwrap();
    io.putstart("Table", 2).unwrap();
    io.put_u32(128).unwrap();
    io.put_u32(0).unwrap();
    io.put_string("RefTable").unwrap();
    io.putstart("RefTable", 3).unwrap();
    io.put_string("./root.tbl").unwrap();
    io.putstart("SimpleOrderedMap", 1).unwrap();
    io.put_string("").unwrap();
    io.put_u32(1).unwrap();
    io.put_u32(1).unwrap();
    io.put_string("ID").unwrap();
    io.put_string("ID").unwrap();
    io.putend().unwrap();
    io.putstart("Array", 3).unwrap();
    io.put_u32(1).unwrap();
    io.put_u32(1).unwrap();
    io.put_u32(1).unwrap();
    io.put_string("ID").unwrap();
    io.putend().unwrap();
    io.put_u64(128).unwrap();
    io.put_bool(false).unwrap();
    io.put_u64(128).unwrap();
    io.put_u64_slice(&parent_rows, false).unwrap();
    io.putend().unwrap();
    io.putend().unwrap();
    io.close().unwrap();

    let shuffled: Vec<usize> = (0..128).rev().collect();
    let reopened = Table::open(TableOptions::new(&wide)).unwrap();
    reopened
        .select_rows(&shuffled)
        .unwrap()
        .save_for_destination(TableOptions::new(&out), &out)
        .unwrap();
    assert_eq!(
        Table::open(TableOptions::new(&out))
            .unwrap()
            .root_row_numbers()
            .unwrap(),
        shuffled.iter().map(|&r| parent_rows[r]).collect::<Vec<_>>()
    );

    // Truncated row map fails cleanly on both readers.
    let bytes = fs::read(&dat_path).unwrap();
    fs::write(&dat_path, &bytes[..bytes.len() - 4]).unwrap();
    assert!(read_selected_ref_rows(&dat_path, "ID", &[0, 1]).is_err());
    assert!(
        reopened
            .resolve_reference_root_for_save(&[0], &["ID".into()])
            .is_err()
    );

    // Reference cycle fails cleanly.
    let cyc_a = dir.path().join("cyc_a.tbl");
    let cyc_b = dir.path().join("cyc_b.tbl");
    Table::open(TableOptions::new(&root))
        .unwrap()
        .select_rows(&[0])
        .unwrap()
        .save(TableOptions::new(&cyc_a))
        .unwrap();
    Table::open(TableOptions::new(&cyc_a))
        .unwrap()
        .select_rows(&[0])
        .unwrap()
        .save(TableOptions::new(&cyc_b))
        .unwrap();
    let TableDatResult::Ref(mut a_dat) = read_table_dat_dispatch(&cyc_a.join("table.dat")).unwrap()
    else {
        panic!("expected RefTable");
    };
    a_dat.parent_relative_path = "./cyc_b.tbl".into();
    write_ref_table_dat(&cyc_a.join("table.dat"), &a_dat).unwrap();
    let mut dummy = Table::open(TableOptions::new(&root)).unwrap();
    dummy.source_path = Some(cyc_a);
    let err = dummy
        .resolve_reference_root_for_save(&[0], &["ID".into()])
        .err()
        .expect("cycle must fail");
    assert!(err.to_string().contains("cycle"), "{err}");
}
