// SPDX-License-Identifier: LGPL-3.0-or-later
//! Rectangular box region.

use ndarray::{ArrayD, IxDyn};

use crate::error::LatticeError;
use crate::region::LCRegion;

/// A rectangular (box) region within a lattice.
///
/// Corresponds to the C++ `LCBox` class. Defined by bottom-left corner
/// (`blc`) and top-right corner (`trc`), inclusive on both ends and clamped
/// to `lattice_shape`.
///
/// # Examples
///
/// ```rust
/// use casa_lattices::{LCBox, LCRegion};
///
/// let region = LCBox::new(vec![1, 1], vec![3, 3], vec![5, 5]);
/// assert!(region.contains(&[2, 2]));
/// assert!(!region.contains(&[0, 0]));
/// assert_eq!(region.bounding_box_shape(), vec![3, 3]);
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LCBox {
    blc: Vec<usize>,
    shape: Vec<usize>,
    lattice_shape: Vec<usize>,
}

impl LCBox {
    /// Creates a strictly validated box region from inclusive `blc` and `trc`
    /// corners, clamping `trc` to `lattice_shape - 1` as in C++ `LCBox`.
    ///
    /// Returns an error if ranks differ, any lattice axis has zero extent, or
    /// `blc[axis] > min(trc[axis], lattice_shape[axis] - 1)` on any axis.
    pub fn try_new(
        blc: Vec<usize>,
        trc: Vec<usize>,
        lattice_shape: Vec<usize>,
    ) -> Result<Self, LatticeError> {
        let ndim = lattice_shape.len();
        if blc.len() != ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: blc.len(),
            });
        }
        if trc.len() != ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: trc.len(),
            });
        }
        let mut shape = Vec::with_capacity(ndim);
        for axis in 0..ndim {
            let limit = lattice_shape[axis];
            if limit == 0 {
                return Err(LatticeError::InvalidTraversal(format!(
                    "LCBox lattice extent on axis {axis} must be positive"
                )));
            }
            let clamped_trc = trc[axis].min(limit - 1);
            if blc[axis] > clamped_trc {
                return Err(LatticeError::InvalidTraversal(format!(
                    "LCBox::try_new - blc {blc:?} must be <= clamped trc on axis {axis}"
                )));
            }
            shape.push(clamped_trc - blc[axis] + 1);
        }
        Ok(Self {
            blc,
            shape,
            lattice_shape,
        })
    }

    /// Creates a box region from bottom-left and top-right corners (inclusive).
    ///
    /// `trc` is clamped to `lattice_shape - 1` on each axis. Inverted corners,
    /// zero-extent lattice axes, or missing corner axes yield an empty box on
    /// the affected axes instead of panicking or extending out of bounds.
    /// Prefer [`Self::try_new`] when invalid inputs should return an error.
    pub fn new(blc: Vec<usize>, trc: Vec<usize>, lattice_shape: Vec<usize>) -> Self {
        let ndim = lattice_shape.len();
        let mut start = Vec::with_capacity(ndim);
        let mut shape = Vec::with_capacity(ndim);
        for (axis, &limit) in lattice_shape.iter().enumerate() {
            match (blc.get(axis).copied(), trc.get(axis).copied()) {
                (Some(b), Some(t)) if limit > 0 => {
                    let clamped_trc = t.min(limit - 1);
                    if b <= clamped_trc {
                        start.push(b);
                        shape.push(clamped_trc - b + 1);
                    } else {
                        start.push(b.min(limit));
                        shape.push(0);
                    }
                }
                _ => {
                    start.push(0);
                    shape.push(0);
                }
            }
        }
        Self {
            blc: start,
            shape,
            lattice_shape,
        }
    }

    /// Creates a box region covering the entire lattice.
    pub fn full(lattice_shape: Vec<usize>) -> Self {
        let blc = vec![0; lattice_shape.len()];
        let shape = lattice_shape.clone();
        Self {
            blc,
            shape,
            lattice_shape,
        }
    }
}

impl LCRegion for LCBox {
    fn lattice_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn bounding_box_start(&self) -> Vec<usize> {
        self.blc.clone()
    }

    fn bounding_box_shape(&self) -> Vec<usize> {
        self.shape.clone()
    }

    fn get_mask(&self) -> ArrayD<bool> {
        ArrayD::from_elem(IxDyn(&self.shape), true)
    }

    fn contains(&self, position: &[usize]) -> bool {
        if position.len() != self.blc.len() {
            return false;
        }
        position
            .iter()
            .zip(self.blc.iter())
            .zip(self.shape.iter())
            .all(|((&p, &start), &len)| p >= start && p - start < len)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::LCComplement;

    #[test]
    fn box_contains() {
        let region = LCBox::new(vec![2, 2], vec![5, 5], vec![10, 10]);
        assert!(region.contains(&[3, 3]));
        assert!(region.contains(&[2, 2]));
        assert!(region.contains(&[5, 5]));
        assert!(!region.contains(&[1, 3]));
        assert!(!region.contains(&[3, 6]));
        assert!(!region.contains(&[]));
        assert!(!region.contains(&[3]));
        assert!(!region.contains(&[3, 3, 0]));
    }

    #[test]
    fn box_mask_all_true() {
        let region = LCBox::new(vec![0, 0], vec![2, 2], vec![5, 5]);
        let mask = region.get_mask();
        assert_eq!(mask.shape(), &[3, 3]);
        assert!(mask.iter().all(|&v| v));
    }

    #[test]
    fn full_box() {
        let region = LCBox::full(vec![4, 6]);
        assert_eq!(region.bounding_box_start(), vec![0, 0]);
        assert_eq!(region.bounding_box_shape(), vec![4, 6]);

        let empty = LCBox::full(vec![0, 5]);
        assert_eq!(empty.bounding_box_start(), vec![0, 0]);
        assert_eq!(empty.bounding_box_shape(), vec![0, 5]);
        assert!(!empty.contains(&[0, 0]));
        assert_eq!(empty.get_mask().shape(), &[0, 5]);
    }

    #[test]
    fn box_clamps_trc_and_handles_inverted_or_max_corners_safely() {
        let clamped = LCBox::new(vec![0, 0], vec![15, 15], vec![10, 10]);
        assert_eq!(clamped.bounding_box_shape(), vec![10, 10]);
        assert!(!clamped.contains(&[12, 12]));
        let comp_mask = LCComplement::new(Box::new(clamped)).get_mask();
        assert_eq!(comp_mask.shape(), &[10, 10]);
        assert!(comp_mask.iter().all(|&v| !v));

        let max_trc = LCBox::new(vec![0], vec![usize::MAX], vec![10]);
        assert_eq!(max_trc.bounding_box_shape(), vec![10]);
        assert!(max_trc.contains(&[9]));
        assert!(!max_trc.contains(&[10]));

        let inverted = LCBox::new(vec![5, 5], vec![2, 2], vec![10, 10]);
        assert_eq!(inverted.bounding_box_shape(), vec![0, 0]);
        assert!(!inverted.contains(&[3, 3]));
        assert_eq!(inverted.get_mask().shape(), &[0, 0]);
    }

    #[test]
    fn try_new_validates_rank_bounds_and_clamps_trc() {
        let clamped = LCBox::try_new(vec![2, 3], vec![20, 20], vec![10, 10]).unwrap();
        assert_eq!(clamped.bounding_box_start(), vec![2, 3]);
        assert_eq!(clamped.bounding_box_shape(), vec![8, 7]);

        assert!(matches!(
            LCBox::try_new(vec![5, 5], vec![2, 2], vec![10, 10]),
            Err(LatticeError::InvalidTraversal(_))
        ));
        assert!(matches!(
            LCBox::try_new(vec![0], vec![5, 5], vec![10, 10]),
            Err(LatticeError::NdimMismatch {
                expected: 2,
                got: 1
            })
        ));
        assert!(matches!(
            LCBox::try_new(vec![0, 0], vec![0, 0], vec![0, 5]),
            Err(LatticeError::InvalidTraversal(_))
        ));
    }
}
