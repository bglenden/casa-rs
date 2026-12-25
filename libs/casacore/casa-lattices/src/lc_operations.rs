// SPDX-License-Identifier: LGPL-3.0-or-later
//! Set-algebra operations on lattice regions.

use ndarray::{ArrayD, Dimension, IxDyn};

use crate::region::LCRegion;

/// Complement (inversion) of a region.
///
/// Corresponds to C++ `LCComplement`. A pixel is inside the complement
/// if and only if it is outside the original region.
#[derive(Debug)]
pub struct LCComplement {
    inner: Box<dyn LCRegion>,
    lattice_shape: Vec<usize>,
}

impl LCComplement {
    /// Creates the complement of a region.
    pub fn new(region: Box<dyn LCRegion>) -> Self {
        let lattice_shape = region.lattice_shape();
        Self {
            inner: region,
            lattice_shape,
        }
    }
}

impl LCRegion for LCComplement {
    fn lattice_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn bounding_box_start(&self) -> Vec<usize> {
        vec![0; self.lattice_shape.len()]
    }

    fn bounding_box_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn get_mask(&self) -> ArrayD<bool> {
        // Full lattice mask, inverted.
        let mut mask = ArrayD::from_elem(IxDyn(&self.lattice_shape), true);
        let inner_mask = self.inner.get_mask();
        let inner_start = self.inner.bounding_box_start();

        for (idx, &val) in inner_mask.indexed_iter() {
            let pos: Vec<usize> = idx
                .slice()
                .iter()
                .zip(inner_start.iter())
                .map(|(&i, &s)| i + s)
                .collect();
            mask[IxDyn(&pos)] = !val;
        }
        mask
    }

    fn contains(&self, position: &[usize]) -> bool {
        !self.inner.contains(position)
    }
}

/// Exclusive upper bound on each axis.
fn ends(region: &dyn LCRegion) -> impl Iterator<Item = usize> {
    region
        .bounding_box_start()
        .into_iter()
        .zip(region.bounding_box_shape())
        .map(|(start, size)| start + size)
}

/// Intersection (AND) of two regions.
///
/// Corresponds to C++ `LCIntersection`.
#[derive(Debug)]
pub struct LCIntersection {
    a: Box<dyn LCRegion>,
    b: Box<dyn LCRegion>,
    lattice_shape: Vec<usize>,
}

impl LCIntersection {
    /// Creates the intersection of two regions.
    pub fn new(a: Box<dyn LCRegion>, b: Box<dyn LCRegion>) -> Self {
        let lattice_shape = a.lattice_shape();
        Self {
            a,
            b,
            lattice_shape,
        }
    }
}

impl LCRegion for LCIntersection {
    fn lattice_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn bounding_box_start(&self) -> Vec<usize> {
        self.a
            .bounding_box_start()
            .into_iter()
            .zip(self.b.bounding_box_start())
            .map(|(a, b)| a.max(b))
            .collect()
    }

    fn bounding_box_shape(&self) -> Vec<usize> {
        self.bounding_box_start()
            .into_iter()
            .zip(ends(&*self.a).zip(ends(&*self.b)))
            .map(|(start, (a, b))| a.min(b).saturating_sub(start))
            .collect()
    }

    fn contains(&self, position: &[usize]) -> bool {
        self.a.contains(position) && self.b.contains(position)
    }
}

/// Union (OR) of two regions.
///
/// Corresponds to C++ `LCUnion`.
#[derive(Debug)]
pub struct LCUnion {
    a: Box<dyn LCRegion>,
    b: Box<dyn LCRegion>,
    lattice_shape: Vec<usize>,
}

impl LCUnion {
    /// Creates the union of two regions.
    pub fn new(a: Box<dyn LCRegion>, b: Box<dyn LCRegion>) -> Self {
        let lattice_shape = a.lattice_shape();
        Self {
            a,
            b,
            lattice_shape,
        }
    }
}

impl LCRegion for LCUnion {
    fn lattice_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn bounding_box_start(&self) -> Vec<usize> {
        self.a
            .bounding_box_start()
            .into_iter()
            .zip(self.b.bounding_box_start())
            .map(|(a, b)| a.min(b))
            .collect()
    }

    fn bounding_box_shape(&self) -> Vec<usize> {
        self.bounding_box_start()
            .into_iter()
            .zip(ends(&*self.a).zip(ends(&*self.b)))
            .map(|(start, (a, b))| a.max(b) - start)
            .collect()
    }

    fn contains(&self, position: &[usize]) -> bool {
        self.a.contains(position) || self.b.contains(position)
    }
}

/// Difference (A minus B) of two regions.
///
/// Corresponds to C++ `LCDifference`.
#[derive(Debug)]
pub struct LCDifference {
    a: Box<dyn LCRegion>,
    b: Box<dyn LCRegion>,
    lattice_shape: Vec<usize>,
}

impl LCDifference {
    /// Creates the difference A minus B.
    pub fn new(a: Box<dyn LCRegion>, b: Box<dyn LCRegion>) -> Self {
        let lattice_shape = a.lattice_shape();
        Self {
            a,
            b,
            lattice_shape,
        }
    }
}

impl LCRegion for LCDifference {
    fn lattice_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn bounding_box_start(&self) -> Vec<usize> {
        self.a.bounding_box_start()
    }

    fn bounding_box_shape(&self) -> Vec<usize> {
        self.a.bounding_box_shape()
    }

    fn contains(&self, position: &[usize]) -> bool {
        self.a.contains(position) && !self.b.contains(position)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LCBox;

    fn make_box(blc: Vec<usize>, trc: Vec<usize>) -> Box<dyn LCRegion> {
        Box::new(LCBox::new(blc, trc, vec![10, 10]))
    }

    #[test]
    fn complement() {
        let region = LCComplement::new(make_box(vec![2, 2], vec![5, 5]));
        assert!(!region.contains(&[3, 3]));
        assert!(region.contains(&[0, 0]));
        assert!(region.contains(&[9, 9]));
        assert_eq!(region.bounding_box_start(), vec![0, 0]);
        assert_eq!(region.bounding_box_shape(), vec![10, 10]);

        let mask = region.get_mask();
        assert!(mask[[0, 0]]);
        assert!(!mask[[2, 2]]);
        assert!(!mask[[5, 5]]);
        assert!(mask[[9, 9]]);
    }

    #[test]
    fn set_masks_use_parent_coordinates_and_inclusive_edges() {
        let a = || make_box(vec![2, 3], vec![4, 4]);
        let b = || make_box(vec![3, 4], vec![5, 5]);
        let overlap = LCIntersection::new(a(), b());
        assert_eq!(overlap.bounding_box_start(), [3, 4]);
        assert_eq!(
            overlap.get_mask(),
            ndarray::array![[true], [true]].into_dyn()
        );
        assert!(!overlap.contains(&[2, 3]));
        assert!(!overlap.contains(&[5, 5]));

        let union = LCUnion::new(a(), b());
        assert_eq!(union.bounding_box_start(), [2, 3]);
        assert_eq!(
            union.get_mask(),
            ndarray::array![
                [true, true, false],
                [true, true, true],
                [true, true, true],
                [false, true, true],
            ]
            .into_dyn()
        );

        let difference = LCDifference::new(a(), b());
        assert_eq!(difference.bounding_box_start(), [2, 3]);
        assert_eq!(
            difference.get_mask(),
            ndarray::array![[true, true], [true, false], [true, false]].into_dyn()
        );
    }

    #[test]
    fn disjoint_intersection_keeps_the_overlapping_axis() {
        let region = LCIntersection::new(
            make_box(vec![2, 3], vec![4, 4]),
            make_box(vec![7, 3], vec![8, 4]),
        );
        let region: &dyn LCRegion = &region;
        assert_eq!(region.bounding_box_start(), [7, 3]);
        assert_eq!(region.get_mask().shape(), &[0, 2]);
    }
}
