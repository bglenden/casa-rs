// SPDX-License-Identifier: LGPL-3.0-or-later

use casa_lattices::{ArrayLattice, Lattice, LatticeMut, PagedArray, TiledShape};
use ndarray::{ArrayD, IxDyn, array, s};

#[test]
fn rectangular_writes_and_strided_reads_use_lattice_coordinates() {
    let mut lattice = ArrayLattice::<f32>::zeros(vec![4, 4]);
    lattice
        .put_slice(&array![[1.0, 2.0], [3.0, 4.0]].into_dyn(), &[1, 1])
        .unwrap();

    assert_eq!(lattice.get_at(&[2, 1]).unwrap(), 3.0);
    assert_eq!(
        lattice.get_slice(&[0, 0], &[2, 2], &[2, 2]).unwrap(),
        array![[0.0, 0.0], [0.0, 4.0]].into_dyn(),
    );
    assert!(lattice.get_at(&[4, 0]).is_err());
}

#[test]
fn a_strided_mask_keeps_partial_bytes_and_edge_tiles_aligned() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("mask.table");
    let shape = TiledShape::with_tile_shape(vec![17, 9, 3, 11], vec![5, 3, 1, 3]).unwrap();
    let mask = ArrayD::from_shape_fn(IxDyn(&[17, 9, 3, 11]), |i| {
        (i[0] + 3 * i[1] + 5 * i[2] + 7 * i[3]) % 17 < 6
    });
    let mut array = PagedArray::<bool>::create_with_cache(shape, &path, 128).unwrap();
    array.put_slice(&mask, &[0; 4]).unwrap();
    array.flush().unwrap();
    drop(array);

    // A casacore tile holds 45 bits, low bit first. Every tile starts
    // on a fresh byte, even where the last x or channel tile is partial.
    let stored = std::fs::read(path.join("table.f0_TSM0")).unwrap();
    const TILES: usize = 4 * 3 * 3 * 4;
    assert_eq!(stored.len(), TILES * 6);
    for (index, &valid) in mask.indexed_iter() {
        let (x, y, pol, chan) = (index[0], index[1], index[2], index[3]);
        let tile = x / 5 + 4 * (y / 3 + 3 * (pol + 3 * (chan / 3)));
        let bit = x % 5 + 5 * (y % 3 + 3 * (chan % 3));
        let actual = (stored[tile * 6 + bit / 8] >> (bit % 8)) & 1;
        assert_eq!(actual, u8::from(valid), "{index:?}");
    }

    // These steps select the final pixel on each axis and visit every tile.
    let reopened = PagedArray::<bool>::open_with_cache(&path, 128).unwrap();
    let mut visits = 0;
    let selected = reopened
        .get_mask_slice_with_tile_check(&[1, 2, 0, 1], &[6, 4, 3, 4], &[3, 2, 1, 3], || {
            visits += 1;
            false
        })
        .unwrap();
    assert_eq!(visits, TILES);
    assert_eq!(selected, mask.slice(s![1..;3, 2..;2, .., 1..;3]).into_dyn());
}
