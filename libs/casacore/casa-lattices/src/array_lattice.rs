// SPDX-License-Identifier: LGPL-3.0-or-later
//! In-memory lattice backed by an `ArrayD<T>`.

use ndarray::{ArrayD, Axis, IxDyn, SliceInfoElem};

use crate::element::LatticeElement;
use crate::error::LatticeError;
use crate::lattice::{Lattice, LatticeMut};

/// An in-memory lattice wrapping an [`ndarray::ArrayD<T>`].
///
/// Corresponds to the C++ `ArrayLattice<T>` class: a simple lattice whose
/// data lives entirely in process memory. This is useful for testing, for
/// small datasets, and as a building block for [`TempLattice`](crate::TempLattice)
/// when the data fits below the paging threshold.
///
/// `ArrayLattice` is always writable, never persistent, and never paged.
///
/// # Examples
///
/// ```rust
/// use casa_lattices::{ArrayLattice, Lattice, LatticeMut};
///
/// // Create a 4×4 lattice of zeros:
/// let mut lat = ArrayLattice::<f64>::zeros(vec![4, 4]);
/// assert_eq!(lat.shape(), &[4, 4]);
/// assert_eq!(lat.nelements(), 16);
///
/// // Set a value and read it back:
/// lat.put_at(3.14, &[1, 2]).unwrap();
/// assert_eq!(lat.get_at(&[1, 2]).unwrap(), 3.14);
/// ```
#[derive(Debug, Clone)]
pub struct ArrayLattice<T: LatticeElement> {
    data: ArrayD<T>,
}

impl<T: LatticeElement> ArrayLattice<T> {
    /// Creates an `ArrayLattice` wrapping an existing array.
    ///
    /// The lattice shape is taken from the array's shape.
    pub fn new(data: ArrayD<T>) -> Self {
        Self { data }
    }

    /// Creates an `ArrayLattice` filled with `T::default()`.
    pub fn zeros(shape: Vec<usize>) -> Self {
        Self {
            data: ArrayD::from_elem(IxDyn(&shape), T::default()),
        }
    }

    /// Returns a shared reference to the underlying array.
    pub fn array(&self) -> &ArrayD<T> {
        &self.data
    }

    /// Returns a mutable reference to the underlying array.
    pub fn array_mut(&mut self) -> &mut ArrayD<T> {
        &mut self.data
    }

    /// Consumes the lattice and returns the underlying array.
    pub fn into_array(self) -> ArrayD<T> {
        self.data
    }
}

impl<T: LatticeElement> From<ArrayD<T>> for ArrayLattice<T> {
    fn from(data: ArrayD<T>) -> Self {
        Self::new(data)
    }
}

/// Validates that `position` is within `shape` bounds.
pub(crate) fn validate_position(position: &[usize], shape: &[usize]) -> Result<(), LatticeError> {
    if position.len() != shape.len() {
        return Err(LatticeError::NdimMismatch {
            expected: shape.len(),
            got: position.len(),
        });
    }
    for (&p, &s) in position.iter().zip(shape.iter()) {
        if p >= s {
            return Err(LatticeError::IndexOutOfBounds {
                index: position.to_vec(),
                shape: shape.to_vec(),
            });
        }
    }
    Ok(())
}

/// Validates slice parameters against a lattice shape.
pub(crate) fn validate_slice(
    start: &[usize],
    slice_shape: &[usize],
    stride: &[usize],
    lattice_shape: &[usize],
) -> Result<(), LatticeError> {
    let ndim = lattice_shape.len();
    for got in [start.len(), slice_shape.len(), stride.len()] {
        if got != ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got,
            });
        }
    }
    for axis in 0..ndim {
        if stride[axis] == 0 {
            return Err(LatticeError::InvalidTraversal(
                "slice stride must be positive".into(),
            ));
        }
        let end = slice_shape[axis]
            .saturating_sub(1)
            .checked_mul(stride[axis])
            .and_then(|span| start[axis].checked_add(span))
            .and_then(|last| last.checked_add(usize::from(slice_shape[axis] > 0)));
        if end.is_none_or(|end| end > lattice_shape[axis]) {
            return Err(LatticeError::SliceOutOfBounds {
                start: start.to_vec(),
                slice_shape: slice_shape.to_vec(),
                stride: stride.to_vec(),
                lattice_shape: lattice_shape.to_vec(),
            });
        }
    }
    Ok(())
}

impl<T: LatticeElement> Lattice<T> for ArrayLattice<T> {
    fn shape(&self) -> &[usize] {
        self.data.shape()
    }

    fn get_at(&self, position: &[usize]) -> Result<T, LatticeError> {
        validate_position(position, self.data.shape())?;
        Ok(self.data[IxDyn(position)].clone())
    }

    fn get_slice(
        &self,
        start: &[usize],
        shape: &[usize],
        stride: &[usize],
    ) -> Result<ArrayD<T>, LatticeError> {
        validate_slice(start, shape, stride, self.data.shape())?;

        let slice_info: Vec<SliceInfoElem> = start
            .iter()
            .zip(shape.iter())
            .zip(stride.iter())
            .enumerate()
            .map(|(axis, ((&s, &n), &st))| {
                let end = if n == 0 { s } else { s + (n - 1) * st + 1 };
                SliceInfoElem::Slice {
                    start: s as isize,
                    end: Some(end as isize),
                    step: st.min(self.data.shape()[axis].max(1)) as isize,
                }
            })
            .collect();

        let view = self.data.slice(slice_info.as_slice());
        Ok(view.to_owned())
    }
}

impl<T: LatticeElement> LatticeMut<T> for ArrayLattice<T> {
    fn put_at(&mut self, value: T, position: &[usize]) -> Result<(), LatticeError> {
        validate_position(position, self.data.shape())?;
        self.data[IxDyn(position)] = value;
        Ok(())
    }

    fn put_slice(&mut self, data: &ArrayD<T>, start: &[usize]) -> Result<(), LatticeError> {
        let ndim = self.data.ndim();
        if start.len() != ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: start.len(),
            });
        }
        if data.ndim() > ndim {
            return Err(LatticeError::NdimMismatch {
                expected: ndim,
                got: data.ndim(),
            });
        }

        // ArrayLattice::doPutSlice treats missing trailing axes as singletons.
        // Fix those coordinates from the back so earlier axes keep their indices.
        let mut view = self.data.view_mut();
        for (axis, &origin) in start.iter().enumerate().rev() {
            let extent = data.shape().get(axis).copied().unwrap_or(1);
            let limit = view.shape()[axis];
            let Some(end) = origin.checked_add(extent).filter(|&end| end <= limit) else {
                return Err(LatticeError::SliceOutOfBounds {
                    start: start.to_vec(),
                    slice_shape: data.shape().to_vec(),
                    stride: vec![1; ndim],
                    lattice_shape: self.data.shape().to_vec(),
                });
            };
            if axis >= data.ndim() {
                view = view.index_axis_move(Axis(axis), origin);
            } else if extent != limit {
                view.slice_axis_inplace(Axis(axis), (origin..end).into());
            }
        }
        view.assign(data);
        Ok(())
    }

    fn set(&mut self, value: T) -> Result<(), LatticeError> {
        self.data.fill(value);
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use casa_core::PrimitiveType;
    use ndarray::Array;
    use num_complex::{Complex32, Complex64};

    #[test]
    fn zeros_shape() {
        let lat = ArrayLattice::<f64>::zeros(vec![3, 4, 5]);
        assert_eq!(lat.shape(), &[3, 4, 5]);
        assert_eq!(lat.ndim(), 3);
        assert_eq!(lat.nelements(), 60);
    }

    #[test]
    fn not_persistent_or_paged() {
        let lat = ArrayLattice::<f32>::zeros(vec![2, 2]);
        assert!(!lat.is_persistent());
        assert!(!lat.is_paged());
        assert!(lat.is_writable());
    }

    #[test]
    fn get_at_put_at_roundtrip() {
        let mut lat = ArrayLattice::<i32>::zeros(vec![3, 4]);
        lat.put_at(42, &[1, 2]).unwrap();
        assert_eq!(lat.get_at(&[1, 2]).unwrap(), 42);
        assert_eq!(lat.get_at(&[0, 0]).unwrap(), 0);
    }

    #[test]
    fn get_at_out_of_bounds() {
        let lat = ArrayLattice::<f64>::zeros(vec![3, 4]);
        assert!(lat.get_at(&[3, 0]).is_err());
        assert!(lat.get_at(&[0, 4]).is_err());
    }

    #[test]
    fn get_at_ndim_mismatch() {
        let lat = ArrayLattice::<f64>::zeros(vec![3, 4]);
        assert!(matches!(
            lat.get_at(&[0]),
            Err(LatticeError::NdimMismatch { .. })
        ));
    }

    #[test]
    fn get_slice_full() {
        let data = Array::from_shape_fn(IxDyn(&[3, 4]), |idx| (idx[0] * 4 + idx[1]) as f64);
        let lat = ArrayLattice::new(data.clone());
        let result = lat.get_slice(&[0, 0], &[3, 4], &[1, 1]).unwrap();
        assert_eq!(result, data);
    }

    #[test]
    fn get_slice_strided() {
        let data = Array::from_shape_fn(IxDyn(&[6, 6]), |idx| (idx[0] * 6 + idx[1]) as f64);
        let lat = ArrayLattice::new(data);
        let result = lat.get_slice(&[1, 1], &[3, 3], &[2, 2]).unwrap();
        assert_eq!(result.shape(), &[3, 3]);
        // The last selected sample lies exactly on the source boundary.
        assert_eq!(result[IxDyn(&[2, 2])], 35.0);
    }

    #[test]
    fn get_slice_out_of_bounds() {
        let lat = ArrayLattice::<f64>::zeros(vec![4, 4]);
        assert!(lat.get_slice(&[2, 2], &[3, 3], &[1, 1]).is_err());
        assert!(matches!(
            lat.get_slice(&[0, 0], &[2], &[1, 1]),
            Err(LatticeError::NdimMismatch {
                expected: 2,
                got: 1
            })
        ));
        assert!(matches!(
            lat.get_slice(&[0, 0], &[2, 2], &[1, 1, 1]),
            Err(LatticeError::NdimMismatch {
                expected: 2,
                got: 3
            })
        ));
        assert!(matches!(
            lat.get_slice(&[0, 0], &[2, 2], &[0, 1]),
            Err(LatticeError::InvalidTraversal(_))
        ));
        assert_eq!(
            lat.get_slice(&[4, 0], &[0, 2], &[1, 1]).unwrap().shape(),
            &[0, 2]
        );
    }

    #[test]
    fn put_slice_writes_subregion() {
        let mut lat = ArrayLattice::<i32>::zeros(vec![4, 4]);
        let patch = Array::from_shape_fn(IxDyn(&[2, 2]), |idx| (idx[0] * 2 + idx[1] + 1) as i32);
        lat.put_slice(&patch, &[1, 1]).unwrap();

        assert_eq!(lat.get_at(&[1, 1]).unwrap(), 1);
        assert_eq!(lat.get_at(&[1, 2]).unwrap(), 2);
        assert_eq!(lat.get_at(&[2, 1]).unwrap(), 3);
        assert_eq!(lat.get_at(&[2, 2]).unwrap(), 4);
        assert_eq!(lat.get_at(&[0, 0]).unwrap(), 0); // untouched
    }

    #[test]
    fn put_slice_fixes_omitted_trailing_axes() {
        let mut lat = ArrayLattice::<i32>::zeros(vec![4, 5, 2, 3]);
        let plane = ndarray::array![[1, 2], [3, 4], [5, 6]]
            .reversed_axes()
            .into_dyn();
        lat.put_slice(&plane, &[1, 2, 1, 2]).unwrap();

        let mut expected = ArrayD::zeros(IxDyn(&[4, 5, 2, 3]));
        for (i, row) in [[1, 3, 5], [2, 4, 6]].iter().enumerate() {
            for (j, &value) in row.iter().enumerate() {
                expected[[i + 1, j + 2, 1, 2]] = value;
            }
        }
        assert_eq!(lat.array(), &expected);
    }

    #[test]
    fn put_slice_rejects_invalid_regions_before_writing() {
        let mut lat = ArrayLattice::<f64>::zeros(vec![4, 4]);
        let patch = ArrayD::from_elem(IxDyn(&[3, 3]), 1.0);
        for start in [[2, 2], [usize::MAX, 0]] {
            assert!(matches!(
                lat.put_slice(&patch, &start),
                Err(LatticeError::SliceOutOfBounds { .. })
            ));
        }
        let line = ArrayD::from_elem(IxDyn(&[2]), 1.0);
        assert!(matches!(
            lat.put_slice(&line, &[1, 4]),
            Err(LatticeError::SliceOutOfBounds { .. })
        ));
        let cube = ArrayD::from_elem(IxDyn(&[2, 2, 1]), 1.0);
        assert!(matches!(
            lat.put_slice(&cube, &[0, 0]),
            Err(LatticeError::NdimMismatch {
                expected: 2,
                got: 3
            })
        ));
        assert!(lat.array().iter().all(|&v| v == 0.0));
    }

    #[test]
    fn set_fills_all() {
        let mut lat = ArrayLattice::<f64>::zeros(vec![3, 3]);
        lat.set(7.0).unwrap();
        for &v in lat.array().iter() {
            assert_eq!(v, 7.0);
        }
    }

    #[test]
    fn apply_transforms() {
        let mut lat = ArrayLattice::new(ArrayD::from_elem(IxDyn(&[2, 3]), 5i32));
        lat.apply(|&v| v * 2).unwrap();
        for &v in lat.array().iter() {
            assert_eq!(v, 10);
        }
    }

    #[test]
    fn copy_data_between_lattices() {
        let src = ArrayLattice::new(Array::from_shape_fn(IxDyn(&[3, 3]), |idx| {
            (idx[0] * 3 + idx[1]) as f64
        }));
        let mut dst = ArrayLattice::<f64>::zeros(vec![3, 3]);
        dst.copy_data(&src).unwrap();
        assert_eq!(dst.array(), src.array());
    }

    #[test]
    fn copy_data_shape_mismatch() {
        let src = ArrayLattice::<f64>::zeros(vec![3, 3]);
        let mut dst = ArrayLattice::<f64>::zeros(vec![4, 4]);
        assert!(matches!(
            dst.copy_data(&src),
            Err(LatticeError::ShapeMismatch { .. })
        ));
    }

    #[test]
    fn get_full_lattice() {
        let data = Array::from_shape_fn(IxDyn(&[2, 3]), |idx| (idx[0] * 3 + idx[1]) as i32);
        let lat = ArrayLattice::new(data.clone());
        let result = lat.get().unwrap();
        assert_eq!(result, data);
    }

    #[test]
    fn from_arrayd_conversion() {
        let data = ArrayD::from_elem(IxDyn(&[2, 2]), 1.0f32);
        let lat: ArrayLattice<f32> = data.clone().into();
        assert_eq!(lat.shape(), &[2, 2]);
        assert_eq!(lat.array(), &data);
    }

    #[test]
    fn all_element_types() {
        fn check<T: LatticeElement + PartialEq>(expected: T, tag: PrimitiveType) {
            let lattice = ArrayLattice::<T>::zeros(vec![2]);
            assert_eq!(T::PRIMITIVE_TYPE, tag);
            assert_eq!(lattice.shape(), &[2]);
            for value in lattice.array() {
                assert_eq!(value, &expected, "{tag:?}");
            }
        }

        check(false, PrimitiveType::Bool);
        check(0u8, PrimitiveType::UInt8);
        check(0i16, PrimitiveType::Int16);
        check(0u16, PrimitiveType::UInt16);
        check(0i32, PrimitiveType::Int32);
        check(0u32, PrimitiveType::UInt32);
        check(0i64, PrimitiveType::Int64);
        check(0.0f32, PrimitiveType::Float32);
        check(0.0f64, PrimitiveType::Float64);
        check(Complex32::new(0.0, 0.0), PrimitiveType::Complex32);
        check(Complex64::new(0.0, 0.0), PrimitiveType::Complex64);
        check(String::new(), PrimitiveType::String);
    }

    #[test]
    fn complex_element_roundtrip() {
        let mut lat = ArrayLattice::<Complex64>::zeros(vec![2, 2]);
        let val = Complex64::new(1.5, -2.5);
        lat.put_at(val, &[0, 1]).unwrap();
        assert_eq!(lat.get_at(&[0, 1]).unwrap(), val);
    }

    #[test]
    fn string_element_roundtrip() {
        let mut lat = ArrayLattice::<String>::zeros(vec![3]);
        lat.put_at("hello".to_string(), &[1]).unwrap();
        assert_eq!(lat.get_at(&[1]).unwrap(), "hello");
        assert_eq!(lat.get_at(&[0]).unwrap(), "");
    }

    #[test]
    fn nice_cursor_shape_small() {
        let lat = ArrayLattice::<f64>::zeros(vec![4, 4]);
        let cursor = lat.nice_cursor_shape();
        assert_eq!(cursor, vec![4, 4]); // Small enough to fit entirely
    }

    #[test]
    fn nice_cursor_shape_large() {
        let lat = ArrayLattice::<f64>::zeros(vec![1024, 1024, 512]);
        let cursor = lat.nice_cursor_shape();
        let product: usize = cursor.iter().product();
        assert!(product <= lat.advised_max_pixels());
        assert_eq!(cursor.len(), 3);
    }
}
