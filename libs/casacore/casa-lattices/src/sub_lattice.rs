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

    fn is_paged(&self) -> bool {
        self.parent.is_paged()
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

    fn is_paged(&self) -> bool {
        self.parent.is_paged()
    }

    fn is_writable(&self) -> bool {
        self.parent.is_writable()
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
        if !self.parent.is_writable() {
            return Err(LatticeError::NotWritable);
        }
        if let Some(parent_pos) = self.region.checked_parent_position(position)? {
            self.parent.put_at(value, &parent_pos)
        } else {
            Ok(())
        }
    }

    fn put_slice(&mut self, data: &ArrayD<T>, start: &[usize]) -> Result<(), LatticeError> {
        if !self.parent.is_writable() {
            return Err(LatticeError::NotWritable);
        }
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
        // A custom LCRegion could still accept points beyond its finite box.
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
        if !self.parent.is_writable() {
            return Err(LatticeError::NotWritable);
        }
        for axis_sizes in IterPositions::new(&self.region.shape) {
            if let Some(parent_pos) = self.region.checked_parent_position(&axis_sizes)? {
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

    fn checked_parent_position(
        &self,
        position: &[usize],
    ) -> Result<Option<Vec<usize>>, LatticeError> {
        crate::array_lattice::validate_position(position, &self.shape)?;
        if self.origin.len() != self.shape.len() {
            return Err(LatticeError::NdimMismatch {
                expected: self.shape.len(),
                got: self.origin.len(),
            });
        }
        let mut parent = Vec::with_capacity(self.shape.len());
        for (&coord, &offset) in position.iter().zip(self.origin.iter()) {
            let translated =
                coord
                    .checked_add(offset)
                    .ok_or_else(|| LatticeError::IndexOutOfBounds {
                        index: position.to_vec(),
                        shape: self.shape.clone(),
                    })?;
            parent.push(translated);
        }
        Ok(self.mask.contains(&parent).then_some(parent))
    }

    fn get_at<T: LatticeElement>(
        &self,
        parent: &impl Lattice<T>,
        position: &[usize],
    ) -> Result<T, LatticeError> {
        match self.checked_parent_position(position)? {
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
        crate::array_lattice::validate_slice(start, shape, stride, &self.shape)?;
        let ndim = self.shape.len();
        for got in [self.origin.len(), parent.ndim()] {
            if got != ndim {
                return Err(LatticeError::NdimMismatch {
                    expected: ndim,
                    got,
                });
            }
        }
        if shape.contains(&0) {
            return Ok(ArrayD::from_elem(IxDyn(shape), T::default()));
        }

        let mut parent_start = Vec::with_capacity(ndim);
        let mut fits_parent = true;
        let parent_shape = parent.shape();
        for axis in 0..ndim {
            let first = self.origin[axis].checked_add(start[axis]).ok_or_else(|| {
                LatticeError::SliceOutOfBounds {
                    start: start.to_vec(),
                    slice_shape: shape.to_vec(),
                    stride: stride.to_vec(),
                    lattice_shape: self.shape.clone(),
                }
            })?;
            let last_offset = (shape[axis] - 1)
                .checked_mul(stride[axis])
                .and_then(|span| first.checked_add(span))
                .and_then(|last| last.checked_add(1));
            if last_offset.is_none_or(|end| end > parent_shape[axis]) {
                fits_parent = false;
            }
            parent_start.push(first);
        }

        let mut pos = vec![0; ndim];
        if fits_parent {
            let mut result = parent.get_slice(&parent_start, shape, stride)?;
            for (idx, val) in result.indexed_iter_mut() {
                for (axis, coordinate) in pos.iter_mut().enumerate() {
                    *coordinate = parent_start[axis] + idx[axis] * stride[axis];
                }
                if !self.mask.contains(&pos) {
                    *val = T::default();
                }
            }
            return Ok(result);
        }

        let mut result = ArrayD::from_elem(IxDyn(shape), T::default());
        for (idx, val) in result.indexed_iter_mut() {
            let mut valid = true;
            for (axis, coordinate) in pos.iter_mut().enumerate() {
                match idx[axis]
                    .checked_mul(stride[axis])
                    .and_then(|step| parent_start[axis].checked_add(step))
                {
                    Some(p) => *coordinate = p,
                    None => {
                        valid = false;
                        break;
                    }
                }
            }
            if valid && self.mask.contains(&pos) {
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

    #[test]
    fn sub_lattice_rejects_out_of_bounds_bad_stride_overflow_and_read_only_parent() {
        let mut lat = ArrayLattice::new(ArrayD::from_shape_fn(IxDyn(&[10, 10]), |idx| {
            (idx[0] * 10 + idx[1]) as i32
        }));
        let region = LCBox::new(vec![2, 3], vec![5, 7], vec![10, 10]);
        let sub = SubLattice::new(&lat, Box::new(region.clone()));

        assert!(matches!(
            sub.get_at(&[4, 0]),
            Err(LatticeError::IndexOutOfBounds { .. })
        ));
        assert!(matches!(
            sub.get_at(&[usize::MAX, 0]),
            Err(LatticeError::IndexOutOfBounds { .. })
        ));
        assert!(matches!(
            sub.get_slice(&[0, 0], &[2], &[1, 1]),
            Err(LatticeError::NdimMismatch {
                expected: 2,
                got: 1
            })
        ));
        assert!(matches!(
            sub.get_slice(&[0, 0], &[2, 2], &[0, 1]),
            Err(LatticeError::InvalidTraversal(_))
        ));
        assert!(matches!(
            sub.get_slice(&[3, 0], &[2, 1], &[1, 1]),
            Err(LatticeError::SliceOutOfBounds { .. })
        ));
        assert!(matches!(
            sub.get_slice(&[usize::MAX, 0], &[1, 1], &[1, 1]),
            Err(LatticeError::SliceOutOfBounds { .. })
        ));
        assert_eq!(
            sub.get_slice(&[4, 0], &[0, 2], &[1, 1]).unwrap().shape(),
            &[0, 2]
        );

        let before = lat.array().clone();
        {
            let mut sub_mut = SubLatticeMut::new(&mut lat, Box::new(region));
            assert!(matches!(
                sub_mut.put_at(99, &[]),
                Err(LatticeError::NdimMismatch {
                    expected: 2,
                    got: 0
                })
            ));
            assert!(matches!(
                sub_mut.put_at(99, &[4, 0]),
                Err(LatticeError::IndexOutOfBounds { .. })
            ));
            assert!(matches!(
                sub_mut.put_at(99, &[usize::MAX, 0]),
                Err(LatticeError::IndexOutOfBounds { .. })
            ));
        }
        assert_eq!(lat.array(), &before);

        struct ReadOnlyParent(ArrayLattice<i32>);
        impl Lattice<i32> for ReadOnlyParent {
            fn shape(&self) -> &[usize] {
                self.0.shape()
            }
            fn is_writable(&self) -> bool {
                false
            }
            fn get_at(&self, p: &[usize]) -> Result<i32, LatticeError> {
                self.0.get_at(p)
            }
            fn get_slice(
                &self,
                s: &[usize],
                sh: &[usize],
                st: &[usize],
            ) -> Result<ArrayD<i32>, LatticeError> {
                self.0.get_slice(s, sh, st)
            }
        }
        impl LatticeMut<i32> for ReadOnlyParent {
            fn put_at(&mut self, _: i32, _: &[usize]) -> Result<(), LatticeError> {
                Err(LatticeError::NotWritable)
            }
            fn put_slice(&mut self, _: &ArrayD<i32>, _: &[usize]) -> Result<(), LatticeError> {
                Err(LatticeError::NotWritable)
            }
            fn set(&mut self, _: i32) -> Result<(), LatticeError> {
                Err(LatticeError::NotWritable)
            }
        }

        let mut ro = ReadOnlyParent(ArrayLattice::zeros(vec![6, 6]));
        let ellipse = LCEllipsoid::new(vec![3.0, 3.0], vec![1.0, 1.0], vec![6, 6]);
        let mut ro_sub = SubLatticeMut::new(&mut ro, Box::new(ellipse));
        assert!(!ro_sub.is_writable());
        assert!(matches!(
            ro_sub.put_at(1, &[0, 0]),
            Err(LatticeError::NotWritable)
        ));
        assert!(matches!(
            ro_sub.put_slice(&ndarray::array![[1]].into_dyn(), &[0, 0]),
            Err(LatticeError::NotWritable)
        ));
        assert!(matches!(ro_sub.set(1), Err(LatticeError::NotWritable)));
    }

    #[test]
    fn sub_lattice_over_paged_array_delegates_paged_and_slices_in_bulk() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sub_paged.table");
        let shape = crate::TiledShape::with_tile_shape(vec![8, 8], vec![4, 4]).unwrap();
        let mut pa = crate::PagedArray::<i32>::create(shape, &path).unwrap();
        let data = ArrayD::from_shape_fn(IxDyn(&[8, 8]), |idx| (idx[0] * 10 + idx[1]) as i32);
        pa.put_slice(&data, &[0, 0]).unwrap();
        pa.flush().unwrap();

        let region = LCEllipsoid::new(vec![4.0, 4.0], vec![2.0, 2.0], vec![8, 8]);
        let sub = SubLattice::new(&pa, Box::new(region));
        assert!(sub.is_paged());
        let slice = sub.get_slice(&[0, 0], &[5, 5], &[1, 1]).unwrap();
        assert_eq!(slice[[0, 0]], 0);
        assert_eq!(slice[[2, 2]], 44);
        assert_eq!(slice[[0, 2]], 24);
    }
}
