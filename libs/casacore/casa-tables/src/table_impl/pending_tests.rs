// SPDX-License-Identifier: LGPL-3.0-or-later
//! Selected reads between unordered writes and partial saves.
use super::{ArrayValue, HashSet, PendingArrayColumn};

fn cell(value: i32) -> ArrayValue {
    ArrayValue::from_i32_vec(vec![value, -value])
}

#[test]
fn pending_array_offsets_follow_the_last_write_after_partial_saves() {
    let mut column = PendingArrayColumn::default();
    column.insert(1, cell(1));
    column.insert(7, cell(2));
    column.insert(7, cell(3));
    assert!(column.latest.is_none());
    assert_eq!(column.get(7), Some(&cell(3)));
    assert!(column.get(5).is_none());

    column.insert(2, cell(4));
    column.insert(7, cell(5));
    column.insert(7, cell(6));
    column.insert(9, cell(7));
    assert!(column.latest.is_some());
    assert_eq!(column.get(7), Some(&cell(6)));
    assert_eq!(column.get(2), Some(&cell(4)));
    assert!(column.get(0).is_none());

    column.discard(&HashSet::from([1, 2]));
    assert_eq!(column.get(7), Some(&cell(6)));
    assert!(column.get(1).is_none() && column.get(2).is_none());
    assert_eq!(column.get(9), Some(&cell(7)));
    column.discard(&HashSet::from([7]));
    assert!(column.get(7).is_none());
    assert!(column.latest.is_none());
    column.insert(4, cell(8));
    assert_eq!(column.get(4), Some(&cell(8)));
    column.discard(&HashSet::from([4, 9]));
    assert!(column.rows.is_empty());
    assert!(column.latest.is_none());
}

#[test]
fn baseline_order_keeps_the_latest_values_for_cached_and_missing_rows() {
    let mut column = PendingArrayColumn::default();
    for offset in 0..64 {
        for block in 0..256 {
            column.insert(block * 128 + offset, cell(block as i32));
        }
    }
    let index = column
        .latest
        .as_ref()
        .expect("indexed once the first baseline ends");
    assert_eq!(index.len(), 64 * 256);
    for row in 0..128 * 256 {
        let expected = (row % 128 < 64).then(|| cell((row / 128) as i32));
        assert_eq!(column.get(row), expected.as_ref());
    }
}
