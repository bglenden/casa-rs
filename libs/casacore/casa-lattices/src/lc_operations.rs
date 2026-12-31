// SPDX-License-Identifier: LGPL-3.0-or-later
//! Set-algebra operations on lattice regions.

use ndarray::{ArrayD, Dimension, IxDyn};

use crate::error::LatticeError;
use crate::region::LCRegion;

fn in_lattice_bounds(position: &[usize], lattice_shape: &[usize]) -> bool {
    position.len() == lattice_shape.len()
        && position
            .iter()
            .zip(lattice_shape.iter())
            .all(|(&coord, &limit)| coord < limit)
}

fn clamped_bbox(region: &dyn LCRegion, lattice_shape: &[usize]) -> (Vec<usize>, Vec<usize>) {
    let ndim = lattice_shape.len();
    let r_start = region.bounding_box_start();
    let r_shape = region.bounding_box_shape();
    if r_start.len() != ndim || r_shape.len() != ndim {
        return (vec![0; ndim], vec![0; ndim]);
    }
    let mut start = Vec::with_capacity(ndim);
    let mut shape = Vec::with_capacity(ndim);
    for axis in 0..ndim {
        let limit = lattice_shape[axis];
        let s = r_start[axis].min(limit);
        let e = s.saturating_add(r_shape[axis]).min(limit);
        start.push(s);
        shape.push(e - s);
    }
    (start, shape)
}

fn validate_matching_lattice_shapes(
    a: &dyn LCRegion,
    b: &dyn LCRegion,
) -> Result<Vec<usize>, LatticeError> {
    let a_shape = a.lattice_shape();
    let b_shape = b.lattice_shape();
    if a_shape != b_shape {
        return Err(LatticeError::ShapeMismatch {
            expected: a_shape,
            got: b_shape,
        });
    }
    Ok(a_shape)
}

/// Complement (inversion) of a region.
///
/// Corresponds to C++ `LCComplement`. A pixel within `lattice_shape` is inside
/// the complement if and only if it is outside the original region.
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
        // Full lattice mask, inverted over the inner bounding box.
        let mut mask = ArrayD::from_elem(IxDyn(&self.lattice_shape), true);
        let inner_mask = self.inner.get_mask();
        let inner_start = self.inner.bounding_box_start();
        let ndim = self.lattice_shape.len();
        if inner_mask.ndim() != ndim || inner_start.len() != ndim {
            return mask;
        }
        let mut pos = IxDyn(&vec![0; ndim]);
        for (idx, &val) in inner_mask.indexed_iter() {
            let mut in_range = true;
            for (dst, (&i, &s)) in pos
                .slice_mut()
                .iter_mut()
                .zip(idx.slice().iter().zip(inner_start.iter()))
            {
                match i.checked_add(s) {
                    Some(coord) => *dst = coord,
                    None => {
                        in_range = false;
                        break;
                    }
                }
            }
            if in_range && let Some(slot) = mask.get_mut(pos.slice()) {
                *slot = !val;
            }
        }
        mask
    }

    fn contains(&self, position: &[usize]) -> bool {
        in_lattice_bounds(position, &self.lattice_shape) && !self.inner.contains(position)
    }
}

/// Intersection (AND) of two regions.
///
/// Corresponds to C++ `LCIntersection`.
#[derive(Debug)]
pub struct LCIntersection {
    a: Box<dyn LCRegion>,
    b: Box<dyn LCRegion>,
    lattice_shape: Vec<usize>,
    start: Vec<usize>,
    shape: Vec<usize>,
}

impl LCIntersection {
    /// Creates a strictly validated intersection, rejecting mismatched lattice shapes.
    pub fn try_new(a: Box<dyn LCRegion>, b: Box<dyn LCRegion>) -> Result<Self, LatticeError> {
        let _ = validate_matching_lattice_shapes(&*a, &*b)?;
        Ok(Self::new(a, b))
    }

    /// Creates the intersection of two regions.
    pub fn new(a: Box<dyn LCRegion>, b: Box<dyn LCRegion>) -> Self {
        let lattice_shape = a.lattice_shape();
        let (a_start, a_shape) = clamped_bbox(&*a, &lattice_shape);
        let (b_start, b_shape) = clamped_bbox(&*b, &lattice_shape);
        let start: Vec<usize> = a_start
            .iter()
            .zip(b_start.iter())
            .map(|(&sa, &sb)| sa.max(sb))
            .collect();
        let shape: Vec<usize> = start
            .iter()
            .enumerate()
            .map(|(axis, &s)| {
                let end_a = a_start[axis] + a_shape[axis];
                let end_b = b_start[axis] + b_shape[axis];
                end_a.min(end_b).saturating_sub(s)
            })
            .collect();
        Self {
            a,
            b,
            lattice_shape,
            start,
            shape,
        }
    }
}

impl LCRegion for LCIntersection {
    fn lattice_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn bounding_box_start(&self) -> Vec<usize> {
        self.start.clone()
    }

    fn bounding_box_shape(&self) -> Vec<usize> {
        self.shape.clone()
    }

    fn contains(&self, position: &[usize]) -> bool {
        in_lattice_bounds(position, &self.lattice_shape)
            && self.a.contains(position)
            && self.b.contains(position)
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
    start: Vec<usize>,
    shape: Vec<usize>,
}

impl LCUnion {
    /// Creates a strictly validated union, rejecting mismatched lattice shapes.
    pub fn try_new(a: Box<dyn LCRegion>, b: Box<dyn LCRegion>) -> Result<Self, LatticeError> {
        let _ = validate_matching_lattice_shapes(&*a, &*b)?;
        Ok(Self::new(a, b))
    }

    /// Creates the union of two regions.
    pub fn new(a: Box<dyn LCRegion>, b: Box<dyn LCRegion>) -> Self {
        let lattice_shape = a.lattice_shape();
        let ndim = lattice_shape.len();
        let (a_start, a_shape) = clamped_bbox(&*a, &lattice_shape);
        let (b_start, b_shape) = clamped_bbox(&*b, &lattice_shape);
        let a_empty = a_shape.contains(&0);
        let b_empty = b_shape.contains(&0);
        let (start, shape) = match (a_empty, b_empty) {
            (true, true) => (vec![0; ndim], vec![0; ndim]),
            (true, false) => (b_start, b_shape),
            (false, true) => (a_start, a_shape),
            (false, false) => {
                let mut start = Vec::with_capacity(ndim);
                let mut shape = Vec::with_capacity(ndim);
                for axis in 0..ndim {
                    let s = a_start[axis].min(b_start[axis]);
                    let e = (a_start[axis] + a_shape[axis]).max(b_start[axis] + b_shape[axis]);
                    start.push(s);
                    shape.push(e - s);
                }
                (start, shape)
            }
        };
        Self {
            a,
            b,
            lattice_shape,
            start,
            shape,
        }
    }
}

impl LCRegion for LCUnion {
    fn lattice_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn bounding_box_start(&self) -> Vec<usize> {
        self.start.clone()
    }

    fn bounding_box_shape(&self) -> Vec<usize> {
        self.shape.clone()
    }

    fn contains(&self, position: &[usize]) -> bool {
        in_lattice_bounds(position, &self.lattice_shape)
            && (self.a.contains(position) || self.b.contains(position))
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
    start: Vec<usize>,
    shape: Vec<usize>,
}

impl LCDifference {
    /// Creates a strictly validated difference, rejecting mismatched lattice shapes.
    pub fn try_new(a: Box<dyn LCRegion>, b: Box<dyn LCRegion>) -> Result<Self, LatticeError> {
        let _ = validate_matching_lattice_shapes(&*a, &*b)?;
        Ok(Self::new(a, b))
    }

    /// Creates the difference A minus B.
    pub fn new(a: Box<dyn LCRegion>, b: Box<dyn LCRegion>) -> Self {
        let lattice_shape = a.lattice_shape();
        let (start, shape) = clamped_bbox(&*a, &lattice_shape);
        Self {
            a,
            b,
            lattice_shape,
            start,
            shape,
        }
    }
}

impl LCRegion for LCDifference {
    fn lattice_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn bounding_box_start(&self) -> Vec<usize> {
        self.start.clone()
    }

    fn bounding_box_shape(&self) -> Vec<usize> {
        self.shape.clone()
    }

    fn contains(&self, position: &[usize]) -> bool {
        in_lattice_bounds(position, &self.lattice_shape)
            && self.a.contains(position)
            && !self.b.contains(position)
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
        assert!(!region.contains(&[10, 0]));
        assert!(!region.contains(&[0, 10]));
        assert!(!region.contains(&[]));
        assert!(!region.contains(&[0]));
        assert!(!region.contains(&[0, 0, 0]));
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

    #[test]
    fn union_with_empty_regions_preserves_exact_bounding_boxes() {
        let empty_at_8 = make_box(vec![8, 8], vec![2, 2]);
        let empty_disjoint = Box::new(LCIntersection::new(
            make_box(vec![2, 3], vec![4, 4]),
            make_box(vec![7, 3], vec![8, 4]),
        ));
        let empty_union = LCUnion::new(empty_at_8, empty_disjoint);
        assert_eq!(empty_union.bounding_box_start(), vec![0, 0]);
        assert_eq!(empty_union.bounding_box_shape(), vec![0, 0]);
        assert_eq!(empty_union.get_mask().len(), 0);

        let empty_at_9 = make_box(vec![9, 9], vec![1, 1]);
        let nonempty = make_box(vec![1, 2], vec![3, 4]);
        let left_empty = LCUnion::new(empty_at_9, nonempty);
        assert_eq!(left_empty.bounding_box_start(), vec![1, 2]);
        assert_eq!(left_empty.bounding_box_shape(), vec![3, 3]);

        let right_empty = LCUnion::new(
            make_box(vec![1, 2], vec![3, 4]),
            make_box(vec![9, 9], vec![1, 1]),
        );
        assert_eq!(right_empty.bounding_box_start(), vec![1, 2]);
        assert_eq!(right_empty.bounding_box_shape(), vec![3, 3]);
    }

    #[test]
    fn try_new_rejects_mismatched_lattice_shapes_and_deep_nesting_is_fast() {
        let small =
            || Box::new(LCBox::new(vec![0, 0], vec![2, 2], vec![5, 5])) as Box<dyn LCRegion>;
        let big =
            || Box::new(LCBox::new(vec![0, 0], vec![8, 8], vec![10, 10])) as Box<dyn LCRegion>;
        assert!(matches!(
            LCIntersection::try_new(small(), big()),
            Err(LatticeError::ShapeMismatch { .. })
        ));
        assert!(matches!(
            LCUnion::try_new(small(), big()),
            Err(LatticeError::ShapeMismatch { .. })
        ));
        assert!(matches!(
            LCDifference::try_new(small(), big()),
            Err(LatticeError::ShapeMismatch { .. })
        ));

        // Cached bounding boxes avoid O(3^D) recursion on deeply nested trees.
        let mut region: Box<dyn LCRegion> = make_box(vec![2, 2], vec![6, 6]);
        for _ in 0..40 {
            region = Box::new(LCUnion::new(region, make_box(vec![2, 2], vec![6, 6])));
        }
        assert_eq!(region.bounding_box_start(), vec![2, 2]);
        assert_eq!(region.bounding_box_shape(), vec![5, 5]);
    }
}
