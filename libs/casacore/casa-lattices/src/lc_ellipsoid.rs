// SPDX-License-Identifier: LGPL-3.0-or-later
//! Ellipsoidal region.

use crate::error::LatticeError;
use crate::region::LCRegion;

/// An ellipsoidal region within a lattice.
///
/// Corresponds to the C++ `LCEllipsoid` class. Defined by a center point
/// and semi-axes lengths. A pixel inside `lattice_shape` belongs to the
/// region if the sum of squared normalized distances from the center is <= 1.
///
/// # Examples
///
/// ```rust
/// use casa_lattices::{LCEllipsoid, LCRegion};
///
/// let region = LCEllipsoid::new(vec![5.0, 5.0], vec![3.0, 3.0], vec![10, 10]);
/// assert!(region.contains(&[5, 5])); // center
/// assert!(region.contains(&[3, 5])); // within semi-axis
/// assert!(!region.contains(&[0, 0])); // outside
/// ```
#[derive(Debug, Clone, PartialEq)]
pub struct LCEllipsoid {
    center: Vec<f64>,
    semi_axes: Vec<f64>,
    blc: Vec<usize>,
    shape: Vec<usize>,
    lattice_shape: Vec<usize>,
    valid: bool,
}

fn compute_bounds(
    center: &[f64],
    semi_axes: &[f64],
    lattice_shape: &[usize],
) -> Result<(Vec<usize>, Vec<usize>), LatticeError> {
    let ndim = lattice_shape.len();
    if center.len() != ndim {
        return Err(LatticeError::NdimMismatch {
            expected: ndim,
            got: center.len(),
        });
    }
    if semi_axes.len() != ndim {
        return Err(LatticeError::NdimMismatch {
            expected: ndim,
            got: semi_axes.len(),
        });
    }
    let mut blc = Vec::with_capacity(ndim);
    let mut shape = Vec::with_capacity(ndim);
    for axis in 0..ndim {
        let limit = lattice_shape[axis];
        if limit == 0 {
            return Err(LatticeError::InvalidTraversal(format!(
                "LCEllipsoid lattice extent on axis {axis} must be positive"
            )));
        }
        let c = center[axis];
        let r = semi_axes[axis];
        if !c.is_finite() || !r.is_finite() || r <= 0.0 {
            return Err(LatticeError::InvalidTraversal(format!(
                "LCEllipsoid axis {axis} requires finite center and positive finite semi-axis"
            )));
        }
        let lo = c - r;
        let hi = c + r;
        if hi < 0.0 || lo > (limit - 1) as f64 {
            return Err(LatticeError::InvalidTraversal(format!(
                "LCEllipsoid does not intersect lattice on axis {axis}"
            )));
        }
        let lo_floor = lo.floor();
        let b = if lo_floor <= 0.0 {
            0
        } else {
            lo_floor as usize
        };
        if b >= limit {
            return Err(LatticeError::InvalidTraversal(format!(
                "LCEllipsoid does not intersect lattice on axis {axis}"
            )));
        }
        let t = (hi.ceil().max(0.0) as usize).min(limit - 1);
        if b > t {
            return Err(LatticeError::InvalidTraversal(format!(
                "LCEllipsoid does not intersect lattice on axis {axis}"
            )));
        }
        blc.push(b);
        shape.push(t - b + 1);
    }
    Ok((blc, shape))
}

impl LCEllipsoid {
    /// Creates a strictly validated ellipsoidal region.
    ///
    /// Returns an error if ranks differ, any lattice extent is zero, any
    /// center or semi-axis is non-finite, any semi-axis is non-positive, or
    /// the ellipsoid does not intersect `lattice_shape`.
    pub fn try_new(
        center: Vec<f64>,
        semi_axes: Vec<f64>,
        lattice_shape: Vec<usize>,
    ) -> Result<Self, LatticeError> {
        let (blc, shape) = compute_bounds(&center, &semi_axes, &lattice_shape)?;
        Ok(Self {
            center,
            semi_axes,
            blc,
            shape,
            lattice_shape,
            valid: true,
        })
    }

    /// Creates an ellipsoidal region.
    ///
    /// - `center`: the center of the ellipsoid (floating-point coordinates).
    /// - `semi_axes`: the semi-axis length along each dimension.
    /// - `lattice_shape`: the shape of the parent lattice.
    ///
    /// Mismatched ranks, zero lattice extents, non-finite or non-positive
    /// parameters, or ellipsoids completely outside `lattice_shape` yield an
    /// empty region instead of panicking. Prefer [`Self::try_new`] when invalid
    /// inputs should return an error.
    pub fn new(center: Vec<f64>, semi_axes: Vec<f64>, lattice_shape: Vec<usize>) -> Self {
        match compute_bounds(&center, &semi_axes, &lattice_shape) {
            Ok((blc, shape)) => Self {
                center,
                semi_axes,
                blc,
                shape,
                lattice_shape,
                valid: true,
            },
            Err(_) => {
                let ndim = lattice_shape.len();
                Self {
                    center,
                    semi_axes,
                    blc: vec![0; ndim],
                    shape: vec![0; ndim],
                    lattice_shape,
                    valid: false,
                }
            }
        }
    }
}

impl LCRegion for LCEllipsoid {
    fn lattice_shape(&self) -> Vec<usize> {
        self.lattice_shape.clone()
    }

    fn bounding_box_start(&self) -> Vec<usize> {
        self.blc.clone()
    }

    fn bounding_box_shape(&self) -> Vec<usize> {
        self.shape.clone()
    }

    fn contains(&self, position: &[usize]) -> bool {
        if !self.valid || position.len() != self.lattice_shape.len() {
            return false;
        }
        if position
            .iter()
            .zip(self.lattice_shape.iter())
            .any(|(&p, &limit)| p >= limit)
        {
            return false;
        }
        let sum: f64 = position
            .iter()
            .zip(self.center.iter())
            .zip(self.semi_axes.iter())
            .map(|((&p, &c), &r)| {
                let d = (p as f64 - c) / r;
                d * d
            })
            .sum();
        sum <= 1.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fractional_center_includes_boundary_pixels_in_the_offset_mask() {
        let region = LCEllipsoid::new(vec![3.5, 4.0], vec![1.5, 1.5], vec![10, 10]);
        assert_eq!(region.bounding_box_start(), [2, 2]);
        assert!(region.contains(&[2, 4]));
        assert!(region.contains(&[5, 4]));
        assert!(!region.contains(&[2, 5]));
        assert!(!region.contains(&[9, 9]));
        assert_eq!(
            region.get_mask(),
            ndarray::array![
                [false, false, true, false, false],
                [false, true, true, true, false],
                [false, true, true, true, false],
                [false, false, true, false, false],
            ]
            .into_dyn()
        );
    }

    #[test]
    fn contains_rejects_wrong_rank_and_out_of_bounds_pixels() {
        let region = LCEllipsoid::new(vec![9.5, 9.5], vec![2.0, 2.0], vec![10, 10]);
        assert!(region.contains(&[9, 9]));
        assert!(!region.contains(&[10, 10]));
        assert!(!region.contains(&[]));
        assert!(!region.contains(&[9]));
        assert!(!region.contains(&[9, 9, 0]));
    }

    #[test]
    fn degenerate_nan_inf_negative_disjoint_and_mismatched_inputs_do_not_panic() {
        let cases = [
            (vec![5.0, 5.0], vec![2.0, 2.0], vec![0, 10]),
            (vec![15.0, 5.0], vec![2.0, 2.0], vec![10, 10]),
            (vec![-5.0, 5.0], vec![1.0, 2.0], vec![10, 10]),
            (vec![10.5, 5.0], vec![1.2, 2.0], vec![10, 10]),
            (vec![5.0, 5.0], vec![-2.0, 2.0], vec![10, 10]),
            (vec![5.0, 5.0], vec![0.0, 2.0], vec![10, 10]),
            (vec![f64::NAN, 5.0], vec![2.0, 2.0], vec![10, 10]),
            (vec![5.0, 5.0], vec![f64::NAN, 2.0], vec![10, 10]),
            (vec![f64::INFINITY, 5.0], vec![2.0, 2.0], vec![10, 10]),
            (vec![5.0, 5.0], vec![f64::INFINITY, 2.0], vec![10, 10]),
            (vec![5.0, 5.0, 5.0], vec![2.0, 2.0], vec![10, 10]),
            (vec![5.0], vec![2.0, 2.0], vec![10, 10]),
        ];
        for (center, radii, shape) in cases {
            assert!(LCEllipsoid::try_new(center.clone(), radii.clone(), shape.clone()).is_err());
            let region = LCEllipsoid::new(center, radii, shape.clone());
            assert_eq!(region.bounding_box_start(), vec![0; shape.len()]);
            assert_eq!(region.bounding_box_shape(), vec![0; shape.len()]);
            assert_eq!(region.get_mask().len(), 0);
            assert!(!region.contains(&[5, 5]));
            assert!(!region.contains(&[0, 0]));
        }

        let valid = LCEllipsoid::try_new(vec![5.0, 5.0], vec![2.0, 2.0], vec![10, 10]).unwrap();
        assert_eq!(valid.bounding_box_start(), vec![3, 3]);
        assert_eq!(valid.bounding_box_shape(), vec![5, 5]);
        assert!(valid.contains(&[5, 5]));
    }
}
