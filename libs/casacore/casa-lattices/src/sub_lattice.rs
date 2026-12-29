// SPDX-License-Identifier: LGPL-3.0-or-later
//! Lattice view restricted by a region.

use ndarray::{ArrayD, Axis, Dimension, IxDyn, Slice};

use crate::element::LatticeElement;
use crate::error::LatticeError;
use crate::lattice::{Lattice, LatticeMut};
use crate::region::LCRegion;

/// A read-only view of a lattice restricted by a region.
///
/// Corresponds to the C++ `SubLattice<T>`. The sub-lattice presents a
/// view whose coordinate system is relative to the region's bounding
/// box. Pixels outside the region are returned as the default value
/// for type `T`.
///
/// # Examples
///
/// ```rust
/// use casa_lattices::*;
/// use ndarray::{ArrayD, IxDyn};
///
/// let data = ArrayD::from_shape_fn(IxDyn(&[10, 10]), |idx| (idx[0] * 10 + idx[1]) as f64);
/// let lat = ArrayLattice::new(data);
/// let region = LCBox::new(vec![2, 3], vec![5, 7], vec![10, 10]);
/// let sub = SubLattice::new(&lat, Box::new(region));
///
/// assert_eq!(sub.shape(), &[4, 5]); // bounding box shape
/// assert_eq!(sub.get_at(&[0, 0]).unwrap(), 23.0); // lat[2, 3]
/// ```
pub struct SubLattice<'a, T: LatticeElement, L: Lattice<T>> {
    parent: &'a L,
    region: SubRegion,
    _phantom: std::marker::PhantomData<T>,
}

impl<'a, T: LatticeElement, L: Lattice<T>> SubLattice<'a, T, L> {
    /// Creates a sub-lattice view restricted by the given region.
    pub fn new(parent: &'a L, region: Box<dyn LCRegion>) -> Self {
        Self {
            parent,
            region: SubRegion::new(region),
            _phantom: std::marker::PhantomData,
        }
    }

    /// Returns the region defining this sub-lattice.
    pub fn region(&self) -> &dyn LCRegion {
        self.region.mask.as_ref()
    }
}

impl<'a, T: LatticeElement, L: Lattice<T>> Lattice<T> for SubLattice<'a, T, L> {
    fn shape(&self) -> &[usize] {
        &self.region.shape
    }

    fn is_writable(&self) -> bool {
        false
    }

    fn get_at(&self, position: &[usize]) -> Result<T, LatticeError> {
        self.region.get_at(self.parent, position)
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        self.region.get_slice(self.parent, start, shape, stride)
    }
}

/// A mutable view of a lattice restricted by a region.
///
/// Like [`SubLattice`] but allows writes. Writes to pixels outside the
/// region are silently ignored. [`LatticeMut::put_slice`] takes one start
/// coordinate per view axis. A lower-rank input occupies a single position
/// on each omitted trailing axis. Excess axes, mismatched start ranks and
/// coordinate overflow are rejected before any pixels are written.
pub struct SubLatticeMut<'a, T: LatticeElement, L: LatticeMut<T>> {
    parent: &'a mut L,
    region: SubRegion,
    _phantom: std::marker::PhantomData<T>,
}

impl<'a, T: LatticeElement, L: LatticeMut<T>> SubLatticeMut<'a, T, L> {
    /// Creates a mutable sub-lattice view.
    pub fn new(parent: &'a mut L, region: Box<dyn LCRegion>) -> Self {
        Self {
            parent,
            region: SubRegion::new(region),
            _phantom: std::marker::PhantomData,
        }
    }
}

impl<'a, T: LatticeElement, L: LatticeMut<T>> Lattice<T> for SubLatticeMut<'a, T, L> {
    fn shape(&self) -> &[usize] {
        &self.region.shape
    }

    fn get_at(&self, position: &[usize]) -> Result<T, LatticeError> {
        self.region.get_at(self.parent, position)
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        self.region.get_slice(self.parent, start, shape, stride)
    }
}

impl<'a, T: LatticeElement, L: LatticeMut<T>> LatticeMut<T> for SubLatticeMut<'a, T, L> {
    fn put_at(&mut self, value: T, position: &[usize]) -> Result<(), LatticeError> {
        if let Some(parent_pos) = self.region.parent_position(position) {
            self.parent.put_at(value, &parent_pos)
        } else {
            Ok(())
        }
    }

    fn put_slice(&mut self, data: &ArrayD<T>, start: &[usize]) -> Result<(), LatticeError> {
        let ndim = self.ndim();
        let origin = &self.region.origin;
        for got in [start.len(), origin.len(), self.parent.ndim()] {
            if got != ndim {
                return Err(LatticeError::NdimMismatch {
                    expected: ndim,
                    got,
                });
            }
        }
        if data.ndim() > ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: data.ndim(),
            });
        }
        if data.is_empty() {
            return Ok(());
        }

        // Check the last translated coordinate on every axis before writing any pixel.
        // As in casacore ArrayLattice::doPutSlice, omitted trailing axes have length one.
        let mut pos = IxDyn(start);
        for (axis, coord) in pos.slice_mut().iter_mut().enumerate() {
            let last = data.shape().get(axis).map_or(0, |n| n - 1);
            *coord = coord
                .checked_add(origin[axis])
                .filter(|&first| first <= usize::MAX - last)
                .ok_or_else(|| LatticeError::SliceOutOfBounds {
                    start: start.to_vec(),
                    slice_shape: data.shape().to_vec(),
                    stride: vec![1; ndim],
                    lattice_shape: self.shape().to_vec(),
                })?;
        }
        // A complement or an ellipsoid can contain points beyond its finite box.
        // Clip the input view before asking the mask, including on omitted axes.
        let mut clipped = None;
        for (axis, &first) in pos.slice().iter().enumerate() {
            let available = self.shape()[axis]
                .saturating_sub(start[axis])
                .min(self.parent.shape()[axis].saturating_sub(first));
            if available == 0 {
                return Ok(());
            }
            if data.shape().get(axis).is_some_and(|&n| n > available) {
                clipped
                    .get_or_insert_with(|| data.view())
                    .slice_axis_inplace(Axis(axis), Slice::from(..available));
            }
        }
        let pixels = match &clipped {
            Some(view) => view.indexed_iter(),
            None => data.indexed_iter(),
        };
        for (idx, val) in pixels {
            for (axis, &i) in idx.slice().iter().enumerate() {
                pos[axis] = origin[axis] + start[axis] + i;
            }
            if self.region.mask.contains(pos.slice()) {
                self.parent.put_at(val.clone(), pos.slice())?;
            }
        }
        Ok(())
    }

    fn set(&mut self, value: T) -> Result<(), LatticeError> {
        for axis_sizes in IterPositions::new(&self.region.shape) {
            if let Some(parent_pos) = self.region.parent_position(&axis_sizes) {
                self.parent.put_at(value.clone(), &parent_pos)?;
            }
        }
        Ok(())
    }
}

struct SubRegion {
    mask: Box<dyn LCRegion>,
    origin: Vec<usize>,
    shape: Vec<usize>,
}

impl SubRegion {
    fn new(mask: Box<dyn LCRegion>) -> Self {
        Self {
            origin: mask.bounding_box_start(),
            shape: mask.bounding_box_shape(),
            mask,
        }
    }

    fn parent_position(&self, position: &[usize]) -> Option<Vec<usize>> {
        let parent: Vec<_> = position
            .iter()
            .zip(&self.origin)
            .map(|(x, offset)| x + offset)
            .collect();
        self.mask.contains(&parent).then_some(parent)
    }

    fn get_at<T: LatticeElement>(
        &self,
        parent: &impl Lattice<T>,
        position: &[usize],
    ) -> Result<T, LatticeError> {
        if position.len() != self.shape.len() {
            return Err(LatticeError::NdimMismatch {
                expected: self.shape.len(),
                got: position.len(),
            });
        }
        match self.parent_position(position) {
            Some(pos) => parent.get_at(&pos),
            None => Ok(T::default()),
        }
    }

    fn get_slice<T: LatticeElement>(
        &self,
        parent: &impl Lattice<T>,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        let ndim = self.shape.len();
        if start.len() != ndim || shape.len() != ndim || stride.len() != ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: start.len(),
            });
        }

        let mut result = ArrayD::from_elem(IxDyn(shape), T::default());
        let mut pos = vec![0; self.origin.len().min(ndim)];
        for (idx, val) in result.indexed_iter_mut() {
            for (axis, coordinate) in pos.iter_mut().enumerate() {
                *coordinate = self.origin[axis] + start[axis] + idx[axis] * stride[axis];
            }
            if self.mask.contains(&pos) {
                *val = parent.get_at(&pos)?;
            }
        }
        Ok(result)
    }
}

/// Iterator over all positions in a given shape.
struct IterPositions {
    shape: Vec<usize>,
    current: Vec<usize>,
    done: bool,
}

impl IterPositions {
    fn new(shape: &[usize]) -> Self {
        let done = shape.contains(&0);
        Self {
            shape: shape.to_vec(),
            current: vec![0; shape.len()],
            done,
        }
    }
}

impl Iterator for IterPositions {
    type Item = Vec<usize>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.done {
            return None;
        }

        let result = self.current.clone();

        // Advance.
        for axis in 0..self.shape.len() {
            self.current[axis] += 1;
            if self.current[axis] < self.shape[axis] {
                return Some(result);
            }
            self.current[axis] = 0;
        }
        self.done = true;
        Some(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{ArrayLattice, LCBox, LCComplement, LCEllipsoid};
    use ndarray::ArrayD;

    #[test]
    fn sub_lattice_read() {
        let data = ArrayD::from_shape_fn(IxDyn(&[10, 10]), |idx| (idx[0] * 10 + idx[1]) as f64);
        let lat = ArrayLattice::new(data);
        let region = LCBox::new(vec![2, 3], vec![5, 7], vec![10, 10]);
        let sub = SubLattice::new(&lat, Box::new(region));

        assert_eq!(sub.shape(), &[4, 5]);
        assert_eq!(sub.get_at(&[0, 0]).unwrap(), 23.0); // lat[2, 3]
        assert_eq!(sub.get_at(&[3, 4]).unwrap(), 57.0); // lat[5, 7]
    }

    #[test]
    fn masked_reads_use_parent_coordinates_and_default_fill() {
        fn check(view: &impl Lattice<i32>) {
            assert_eq!(view.get_at(&[0, 0]).unwrap(), 0);
            assert_eq!(view.get_at(&[0, 2]).unwrap(), 25);
            let slice = view.get_slice(&[1, 0], &[2, 3], &[1, 2]).unwrap();
            assert_eq!(slice, ndarray::array![[0, 35, 0], [43, 45, 47]].into_dyn());
        }

        let data = ArrayD::from_shape_fn(IxDyn(&[10, 10]), |idx| (idx[0] * 10 + idx[1]) as i32);
        let mut lat = ArrayLattice::new(data);
        let region = LCEllipsoid::new(vec![4.0, 5.0], vec![2.0, 2.0], vec![10, 10]);
        check(&SubLattice::new(&lat, Box::new(region.clone())));
        let mut view = SubLatticeMut::new(&mut lat, Box::new(region));
        check(&view);
        view.put_slice(&ndarray::array![[7, 8, 9]].into_dyn(), &[0, 0])
            .unwrap();
        assert_eq!(lat.get_at(&[2, 3]).unwrap(), 23);
        assert_eq!(lat.get_at(&[2, 5]).unwrap(), 9);
    }

    #[test]
    fn put_slice_places_a_plane_at_the_requested_channel() {
        let mut lat = ArrayLattice::<i32>::zeros(vec![7, 8, 7]);
        let region = LCBox::new(vec![1, 2, 1], vec![4, 5, 4], vec![7, 8, 7]);
        let mut view = SubLatticeMut::new(&mut lat, Box::new(region));
        let plane = ndarray::array![[1, 3, 5], [2, 4, 6]].into_dyn();
        view.put_slice(&plane, &[1, 0, 2]).unwrap();

        // casacore appends singleton axes to the input, leaving other channels alone.
        let mut expected = ArrayD::zeros(IxDyn(&[7, 8, 7]));
        for (i, value) in (1..=6).enumerate() {
            expected[[2 + i % 2, 2 + i / 2, 3]] = value;
        }
        assert_eq!(lat.array(), &expected);
    }

    #[test]
    fn put_slice_clips_both_axes_before_testing_the_mask() {
        let shape = vec![4, 4];
        let corner = LCBox::new(vec![0, 0], vec![1, 1], shape.clone());
        let masks: [Box<dyn LCRegion>; 2] = [
            Box::new(LCComplement::new(Box::new(corner))),
            Box::new(LCEllipsoid::new(vec![3.5; 2], vec![2.1; 2], shape.clone())),
        ];
        for mask in masks {
            let mut lat = ArrayLattice::<i32>::zeros(shape.clone());
            let origin = mask.bounding_box_start();
            let at = |x, y| [x - origin[0], y - origin[1]];
            let mut view = SubLatticeMut::new(&mut lat, mask);
            let line = ndarray::array![7, 8].into_dyn();
            view.put_slice(&line, &at(3, 2)).unwrap();
            view.put_slice(&line, &at(2, 4)).unwrap(); // omitted axis outside the view
            let column = ndarray::array![[9, 10]].into_dyn();
            view.put_slice(&column, &at(2, 3)).unwrap();

            let mut expected = ArrayD::zeros(IxDyn(&shape));
            expected[[3, 2]] = 7;
            expected[[2, 3]] = 9;
            assert_eq!(lat.array(), &expected);
        }
    }

    #[test]
    fn put_slice_rejects_extra_axes_and_bad_starts_before_writing() {
        let mut lat = ArrayLattice::<i32>::zeros(vec![5, 5]);
        let region = LCBox::new(vec![1, 1], vec![3, 3], vec![5, 5]);
        let mut view = SubLatticeMut::new(&mut lat, Box::new(region));
        let patch = ndarray::array![[1, 2], [3, 4]].into_dyn();
        for start in [&[0][..], &[0, 0, 0]] {
            assert!(matches!(
                view.put_slice(&patch, start),
                Err(LatticeError::NdimMismatch { expected: 2, got }) if got == start.len()
            ));
        }
        for depth in [1, 2] {
            let cube = ArrayD::from_elem(IxDyn(&[2, 2, depth]), 7);
            assert!(matches!(
                view.put_slice(&cube, &[0, 0]),
                Err(LatticeError::NdimMismatch {
                    expected: 2,
                    got: 3
                })
            ));
        }
        for x in [usize::MAX, usize::MAX - 1] {
            assert!(matches!(
                view.put_slice(&patch, &[x, 0]),
                Err(LatticeError::SliceOutOfBounds { .. })
            ));
        }
        assert!(lat.array().iter().all(|&v| v == 0));
    }

    #[test]
    fn sub_lattice_mut_write() {
        let mut lat = ArrayLattice::<f64>::zeros(vec![10, 10]);
        let region = LCBox::new(vec![2, 2], vec![4, 4], vec![10, 10]);
        {
            let mut sub = SubLatticeMut::new(&mut lat, Box::new(region));
            sub.put_at(99.0, &[0, 0]).unwrap(); // writes to lat[2, 2]
            sub.put_at(88.0, &[2, 2]).unwrap(); // writes to lat[4, 4]
        }
        assert_eq!(lat.get_at(&[2, 2]).unwrap(), 99.0);
        assert_eq!(lat.get_at(&[4, 4]).unwrap(), 88.0);
        assert_eq!(lat.get_at(&[0, 0]).unwrap(), 0.0); // untouched
    }

    #[test]
    fn sub_lattice_mut_set() {
        let mut lat = ArrayLattice::<f64>::zeros(vec![6, 6]);
        let region = LCBox::new(vec![1, 1], vec![2, 2], vec![6, 6]);
        {
            let mut sub = SubLatticeMut::new(&mut lat, Box::new(region));
            sub.set(5.0).unwrap();
        }
        // Only [1..3, 1..3] should be set.
        assert_eq!(lat.get_at(&[1, 1]).unwrap(), 5.0);
        assert_eq!(lat.get_at(&[2, 2]).unwrap(), 5.0);
        assert_eq!(lat.get_at(&[0, 0]).unwrap(), 0.0);
        assert_eq!(lat.get_at(&[3, 3]).unwrap(), 0.0);
    }
}
