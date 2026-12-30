// SPDX-License-Identifier: LGPL-3.0-or-later

use ndarray::{ArrayD, IxDyn};

use crate::{Lattice, LatticeError, LatticeMut, PagedArray, TiledShape};

#[test]
fn put_slice_rejects_rank_mismatch_and_overflow_without_mutating() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("paged_slice_validation.table");
    let shape = vec![4, 4];
    let sentinel = ArrayD::from_shape_fn(IxDyn(&shape), |p| (20 + p[0] + 4 * p[1]) as f32);
    let mut array = PagedArray::<f32>::create(
        TiledShape::with_tile_shape(shape.clone(), vec![2, 2]).unwrap(),
        &path,
    )
    .unwrap();
    array.put_slice(&sentinel, &[0, 0]).unwrap();
    array.flush().unwrap();

    let extra_rank = ArrayD::from_elem(IxDyn(&[1, 1, 1]), 99.0f32);
    assert!(matches!(
        array.put_slice(&extra_rank, &[0, 0]),
        Err(LatticeError::NdimMismatch { .. })
    ));
    let patch = ArrayD::from_shape_vec(IxDyn(&[2, 1]), vec![71.0, 72.0]).unwrap();
    for start in [[usize::MAX, 0], [3, 0]] {
        assert!(matches!(
            array.put_slice(&patch, &start),
            Err(LatticeError::ShapeMismatch { .. })
        ));
    }
    let bad_trailing = ArrayD::from_elem(IxDyn(&[2]), 99.0f32);
    assert!(matches!(
        array.put_slice(&bad_trailing, &[3, 0]),
        Err(LatticeError::ShapeMismatch { .. })
    ));
    assert!(matches!(
        array.put_slice(&bad_trailing, &[0, 4]),
        Err(LatticeError::ShapeMismatch { .. })
    ));
    array.flush().unwrap();
    drop(array);

    let mut reopened = PagedArray::<f32>::open(&path).unwrap();
    assert_eq!(reopened.get().unwrap(), sentinel);

    let trailing = ArrayD::from_shape_vec(IxDyn(&[2]), vec![81.0, 82.0]).unwrap();
    reopened.put_slice(&trailing, &[1, 2]).unwrap();
    reopened.put_slice(&patch, &[1, 1]).unwrap();
    reopened.flush().unwrap();
    drop(reopened);

    let mut expected = sentinel;
    expected[[1, 2]] = 81.0;
    expected[[2, 2]] = 82.0;
    expected[[1, 1]] = 71.0;
    expected[[2, 1]] = 72.0;
    assert_eq!(
        PagedArray::<f32>::open(&path).unwrap().get().unwrap(),
        expected
    );
}
