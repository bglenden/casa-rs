// SPDX-License-Identifier: LGPL-3.0-or-later
//! N-axis linear coordinate.
//!
//! [`LinearCoordinate`] implements a general linear transformation between
//! pixel and world coordinates:
//!
//! ```text
//! world = crval + cdelt * PC * (pixel - crpix)
//! ```
//!
//! where `PC` is a rotation/coupling matrix (identity by default), `cdelt`
//! is the axis increment vector, `crval` is the reference world value, and
//! `crpix` is the reference pixel position.
//!
//! This corresponds to C++ `LinearCoordinate`.

use casa_core::{ArrayValue, RecordValue, ScalarValue, Value};
use ndarray::{Array2, ArrayView2, ArrayViewMut2, Axis, ShapeBuilder};

use crate::coordinate::{Coordinate, CoordinateType};
use crate::error::CoordinateError;
use crate::record_utils::{get_optional_vec_string, get_required_vec_f64};

/// An N-axis linear coordinate with an affine pixel-to-world mapping.
///
/// The transformation follows the FITS WCS linear convention:
///
/// ```text
/// world[i] = crval[i] + cdelt[i] * sum_j(PC[i][j] * (pixel[j] - crpix[j]))
/// ```
///
/// The PC matrix defaults to the identity, making the transformation a simple
/// scale-and-shift along each axis independently.
///
/// Corresponds to C++ `LinearCoordinate`.
#[derive(Debug, Clone)]
pub struct LinearCoordinate {
    crval: Vec<f64>,
    cdelt: Vec<f64>,
    crpix: Vec<f64>,
    pc: Array2<f64>,
    names: Vec<String>,
    units: Vec<String>,
}

impl LinearCoordinate {
    /// Yields world coordinates for one pixel vector of the checked length.
    pub(crate) fn world_values(&self, pixel: &[f64]) -> impl Iterator<Item = f64> {
        debug_assert_eq!(pixel.len(), self.n_axes());
        (0..self.n_axes()).map(move |i| {
            let mut rotated = 0.0;
            for (j, (value, reference)) in pixel.iter().zip(&self.crpix).enumerate() {
                rotated += self.pc[[i, j]] * (value - reference);
            }
            self.crval[i] + self.cdelt[i] * rotated
        })
    }

    pub(crate) fn to_pixel_columns(
        &self,
        world: ArrayView2<'_, f64>,
        mut pixels: ArrayViewMut2<'_, f64>,
    ) -> Result<(), CoordinateError> {
        if world.ncols() == 0 {
            return Ok(());
        }
        self.validate_increments()?;
        let inverse = invert_matrix(&self.pc)?;
        let mut scaled = vec![0.0; self.n_axes()];
        for (input, mut output) in world.axis_iter(Axis(1)).zip(pixels.axis_iter_mut(Axis(1))) {
            if input.iter().any(|value| !value.is_finite()) {
                return Err(CoordinateError::ConversionFailed(
                    "non-finite linear world coordinate".into(),
                ));
            }
            self.scale_world(input.iter().copied(), &mut scaled);
            self.project_to_pixel(&inverse, &scaled, output.iter_mut());
            if output.iter().any(|value| !value.is_finite()) {
                return Err(CoordinateError::ConversionFailed(
                    "non-finite linear pixel coordinate".into(),
                ));
            }
        }
        Ok(())
    }

    fn validate_increments(&self) -> Result<(), CoordinateError> {
        if let Some(axis) = self
            .cdelt
            .iter()
            .position(|value| !value.is_finite() || *value == 0.0)
        {
            return Err(CoordinateError::ConversionFailed(format!(
                "zero or non-finite increment on axis {axis}"
            )));
        }
        Ok(())
    }

    fn scale_world(&self, world: impl IntoIterator<Item = f64>, scaled: &mut [f64]) {
        for (axis, (world, output)) in world.into_iter().zip(scaled).enumerate() {
            *output = (world - self.crval[axis]) / self.cdelt[axis];
        }
    }

    fn project_to_pixel<'a>(
        &self,
        inverse: &Array2<f64>,
        scaled: &[f64],
        output: impl IntoIterator<Item = &'a mut f64>,
    ) {
        for (axis, pixel) in output.into_iter().enumerate() {
            let mut sum = 0.0;
            for (index, scaled) in scaled.iter().enumerate() {
                sum += inverse[[axis, index]] * scaled;
            }
            *pixel = sum + self.crpix[axis];
        }
    }

    /// Creates a new linear coordinate with `naxes` axes and default values.
    ///
    /// The reference value, reference pixel, and all increments default to 0.0
    /// (increments default to 1.0). Axis names default to `"Linear1"`,
    /// `"Linear2"`, etc. Units default to empty strings. The PC matrix
    /// defaults to the identity.
    ///
    /// # Panics
    ///
    /// Panics if `naxes` is 0.
    pub fn new(naxes: usize, names: Vec<String>, units: Vec<String>) -> Self {
        assert!(naxes > 0, "LinearCoordinate requires at least 1 axis");
        let names = if names.len() == naxes {
            names
        } else {
            (1..=naxes).map(|i| format!("Linear{i}")).collect()
        };
        let units = if units.len() == naxes {
            units
        } else {
            vec![String::new(); naxes]
        };
        Self {
            crval: vec![0.0; naxes],
            cdelt: vec![1.0; naxes],
            crpix: vec![0.0; naxes],
            pc: Array2::eye(naxes),
            names,
            units,
        }
    }

    /// Sets the reference world values. Returns `self` for chaining.
    ///
    /// # Panics
    ///
    /// Panics if `crval.len()` does not match the number of axes.
    pub fn with_reference_value(mut self, crval: Vec<f64>) -> Self {
        assert_eq!(crval.len(), self.n_axes());
        self.crval = crval;
        self
    }

    /// Sets the reference pixel positions. Returns `self` for chaining.
    ///
    /// # Panics
    ///
    /// Panics if `crpix.len()` does not match the number of axes.
    pub fn with_reference_pixel(mut self, crpix: Vec<f64>) -> Self {
        assert_eq!(crpix.len(), self.n_axes());
        self.crpix = crpix;
        self
    }

    /// Sets the axis increments. Returns `self` for chaining.
    ///
    /// # Panics
    ///
    /// Panics if `cdelt.len()` does not match the number of axes.
    pub fn with_increment(mut self, cdelt: Vec<f64>) -> Self {
        assert_eq!(cdelt.len(), self.n_axes());
        self.cdelt = cdelt;
        self
    }

    /// Sets the PC (rotation/coupling) matrix. Returns `self` for chaining.
    ///
    /// # Panics
    ///
    /// Panics if the matrix shape is not `(naxes, naxes)`.
    pub fn with_pc_matrix(mut self, pc: Array2<f64>) -> Self {
        let n = self.n_axes();
        assert_eq!(pc.shape(), [n, n]);
        self.pc = pc;
        self
    }

    /// Returns the number of axes.
    fn n_axes(&self) -> usize {
        self.crval.len()
    }

    /// Returns a reference to the PC rotation/coupling matrix.
    pub fn pc_matrix(&self) -> &Array2<f64> {
        &self.pc
    }

    /// This coordinate over only its axes `kept`, in that order.
    ///
    /// `None` if `kept` is empty, or if the PC matrix couples a kept axis
    /// with a dropped one, so that the dropped axis's value would move the
    /// kept axes' world values or theirs move it. Without coupling, the kept
    /// axes convert exactly as before, whatever the dropped axes hold.
    pub fn kept_axes(&self, kept: &[usize]) -> Option<Self> {
        let n = self.n_axes();
        if kept.is_empty() {
            return None;
        }
        let mut seen = vec![false; n];
        for &axis in kept {
            if axis >= n || seen[axis] {
                return None;
            }
            seen[axis] = true;
        }
        let dropped = (0..n).filter(|&axis| !seen[axis]);
        let coupled = dropped
            .flat_map(|axis| kept.iter().map(move |&k| (axis, k)))
            .any(|(axis, k)| self.pc[[k, axis]] != 0.0 || self.pc[[axis, k]] != 0.0);
        if coupled {
            return None;
        }
        let pick = |values: &[f64]| kept.iter().map(|&k| values[k]).collect();
        Some(Self {
            crval: pick(&self.crval),
            cdelt: pick(&self.cdelt),
            crpix: pick(&self.crpix),
            pc: Array2::from_shape_fn((kept.len(), kept.len()), |(i, j)| {
                self.pc[[kept[i], kept[j]]]
            }),
            names: kept.iter().map(|&k| self.names[k].clone()).collect(),
            units: kept.iter().map(|&k| self.units[k].clone()).collect(),
        })
    }

    /// Reconstructs a linear coordinate from a serialized record.
    pub fn from_record(rec: &RecordValue) -> Result<Self, CoordinateError> {
        let crval = get_required_vec_f64(rec, "crval")?;
        let cdelt = get_required_vec_f64(rec, "cdelt")?;
        let crpix = get_required_vec_f64(rec, "crpix")?;
        let naxes = crval.len();

        if naxes == 0 || cdelt.len() != naxes || crpix.len() != naxes {
            return Err(CoordinateError::InvalidRecord(
                "linear coordinate axis vectors must have matching non-zero lengths".into(),
            ));
        }
        if cdelt.iter().chain(&crpix).any(|value| !value.is_finite()) {
            return Err(CoordinateError::InvalidRecord(
                "linear coordinate increments and reference pixels must be finite".into(),
            ));
        }

        let names = get_optional_vec_string(rec, "axes").unwrap_or_default();
        let units = get_optional_vec_string(rec, "units").unwrap_or_default();

        let mut coord = Self::new(naxes, names, units)
            .with_reference_value(crval)
            .with_increment(cdelt)
            .with_reference_pixel(crpix);

        if rec.get("pc").is_some() {
            let pc_flat = get_required_vec_f64(rec, "pc")?;
            let expected = naxes.checked_mul(naxes).ok_or_else(|| {
                CoordinateError::InvalidRecord("linear pc matrix size overflow".into())
            })?;
            if pc_flat.len() != expected {
                return Err(CoordinateError::InvalidRecord(format!(
                    "linear pc matrix has {} elements, expected {expected}",
                    pc_flat.len(),
                )));
            }
            if pc_flat.iter().any(|value| !value.is_finite()) {
                return Err(CoordinateError::InvalidRecord(
                    "linear pc matrix values must be finite".into(),
                ));
            }
            // casacore's matrix is the transpose of the FITS PC matrix this
            // coordinate holds (`LinearXform`: `pc[i*n+j] = pcIn(j,i)`), so
            // its elements in row order are the PC's in column order.
            let pc = Array2::from_shape_vec((naxes, naxes).f(), pc_flat).map_err(|err| {
                CoordinateError::InvalidRecord(format!("invalid linear pc matrix: {err}"))
            })?;
            coord = coord.with_pc_matrix(pc.as_standard_layout().into_owned());
        }

        Ok(coord)
    }
}

impl Coordinate for LinearCoordinate {
    fn coordinate_type(&self) -> CoordinateType {
        CoordinateType::Linear
    }

    fn n_pixel_axes(&self) -> usize {
        self.n_axes()
    }

    fn n_world_axes(&self) -> usize {
        self.n_axes()
    }

    fn to_world(&self, pixel: &[f64]) -> Result<Vec<f64>, CoordinateError> {
        let n = self.n_axes();
        if pixel.len() != n {
            return Err(CoordinateError::DimensionMismatch {
                expected: n,
                got: pixel.len(),
            });
        }
        if pixel.iter().any(|value| !value.is_finite()) {
            return Err(CoordinateError::ConversionFailed(
                "non-finite linear pixel coordinate".into(),
            ));
        }

        let world: Vec<f64> = self.world_values(pixel).collect();
        if world.iter().any(|value| !value.is_finite()) {
            return Err(CoordinateError::ConversionFailed(
                "non-finite linear world coordinate".into(),
            ));
        }
        Ok(world)
    }

    fn to_pixel(&self, world: &[f64]) -> Result<Vec<f64>, CoordinateError> {
        let n = self.n_axes();
        if world.len() != n {
            return Err(CoordinateError::DimensionMismatch {
                expected: n,
                got: world.len(),
            });
        }
        if world.iter().any(|value| !value.is_finite()) {
            return Err(CoordinateError::ConversionFailed(
                "non-finite linear world coordinate".into(),
            ));
        }

        // Compute (world - crval) / cdelt
        self.validate_increments()?;
        let mut scaled = vec![0.0; n];
        self.scale_world(world.iter().copied(), &mut scaled);

        // Invert PC matrix: pixel = crpix + PC^-1 * scaled
        let inv_pc = invert_matrix(&self.pc)?;

        let mut pixel = vec![0.0; n];
        self.project_to_pixel(&inv_pc, &scaled, &mut pixel);
        if pixel.iter().any(|value| !value.is_finite()) {
            return Err(CoordinateError::ConversionFailed(
                "non-finite linear pixel coordinate".into(),
            ));
        }

        Ok(pixel)
    }

    fn reference_value(&self) -> Vec<f64> {
        self.crval.clone()
    }

    fn reference_pixel(&self) -> Vec<f64> {
        self.crpix.clone()
    }

    fn increment(&self) -> Vec<f64> {
        self.cdelt.clone()
    }

    fn axis_names(&self) -> Vec<String> {
        self.names.clone()
    }

    fn axis_units(&self) -> Vec<String> {
        self.units.clone()
    }
}

impl LinearCoordinate {
    pub(crate) fn to_record(&self) -> RecordValue {
        let mut rec = RecordValue::default();
        let n = self.n_axes();

        rec.upsert(
            "coordinate_type",
            Value::Scalar(ScalarValue::String("Linear".into())),
        );
        rec.upsert("naxes", Value::Scalar(ScalarValue::Int32(n as i32)));
        rec.upsert(
            "crval",
            Value::Array(casa_core::ArrayValue::from_f64_vec(self.crval.clone())),
        );
        rec.upsert(
            "cdelt",
            Value::Array(casa_core::ArrayValue::from_f64_vec(self.cdelt.clone())),
        );
        rec.upsert(
            "crpix",
            Value::Array(casa_core::ArrayValue::from_f64_vec(self.crpix.clone())),
        );
        // casacore's matrix, the PC's transpose (see `from_record`).
        rec.upsert(
            "pc",
            Value::Array(ArrayValue::Float64(
                ndarray::ArrayD::from_shape_vec(
                    ndarray::IxDyn(&[n, n]).f(),
                    self.pc.iter().copied().collect(),
                )
                .expect("linear pc matrix shape should match axis count"),
            )),
        );
        rec.upsert(
            "axes",
            Value::Array(casa_core::ArrayValue::from_string_vec(self.names.clone())),
        );
        rec.upsert(
            "units",
            Value::Array(casa_core::ArrayValue::from_string_vec(self.units.clone())),
        );

        rec
    }
}

/// Inverts a square matrix using row-equilibrated Gauss-Jordan elimination with partial pivoting.
///
/// Returns [`CoordinateError::SingularTransform`] if the matrix contains
/// non-finite values, is rank-deficient, or its inverse overflows to non-finite.
pub(crate) fn invert_matrix(m: &Array2<f64>) -> Result<Array2<f64>, CoordinateError> {
    let n = m.nrows();
    assert_eq!(n, m.ncols());
    if m.iter().any(|value| !value.is_finite()) {
        return Err(CoordinateError::SingularTransform("non-finite PC matrix"));
    }

    // Equilibrate rows by infinity norm so elimination is scale-invariant:
    // M = D * A => M^-1 = A^-1 * D^-1, where every row of A has max |a_ij| = 1.
    let mut row_scale = vec![0.0; n];
    let mut aug = Array2::zeros((n, 2 * n));
    for i in 0..n {
        let mut scale = 0.0_f64;
        for j in 0..n {
            scale = scale.max(m[[i, j]].abs());
        }
        if scale == 0.0 {
            return Err(CoordinateError::SingularTransform("singular PC matrix"));
        }
        row_scale[i] = scale;
        for j in 0..n {
            aug[[i, j]] = m[[i, j]] / scale;
        }
        aug[[i, n + i]] = 1.0;
    }

    // Equilibrated rows start at unit infinity norm, so a rank-deficient pivot
    // decays to O(n * eps) regardless of the original matrix scale.
    let pivot_tol = (n as f64) * 64.0 * f64::EPSILON;

    // Forward elimination with partial pivoting
    for col in 0..n {
        let mut max_val = aug[[col, col]].abs();
        let mut max_row = col;
        for row in (col + 1)..n {
            let val = aug[[row, col]].abs();
            if val > max_val {
                max_val = val;
                max_row = row;
            }
        }

        if !max_val.is_finite() || max_val <= pivot_tol {
            return Err(CoordinateError::SingularTransform("singular PC matrix"));
        }

        if max_row != col {
            for j in 0..2 * n {
                let tmp = aug[[col, j]];
                aug[[col, j]] = aug[[max_row, j]];
                aug[[max_row, j]] = tmp;
            }
        }

        let pivot = aug[[col, col]];
        for j in 0..2 * n {
            aug[[col, j]] /= pivot;
        }

        for row in 0..n {
            if row != col {
                let factor = aug[[row, col]];
                if factor != 0.0 {
                    for j in 0..2 * n {
                        aug[[row, j]] -= factor * aug[[col, j]];
                    }
                }
            }
        }
    }

    // Recover M^-1 = A^-1 * D^-1 and verify finiteness.
    let mut inv = Array2::zeros((n, n));
    for i in 0..n {
        for j in 0..n {
            let value = aug[[i, n + j]] / row_scale[j];
            if !value.is_finite() {
                return Err(CoordinateError::SingularTransform("singular PC matrix"));
            }
            inv[[i, j]] = value;
        }
    }

    Ok(inv)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_linear_identity() {
        let coord = LinearCoordinate::new(2, vec![], vec![]);
        let pixel = vec![10.0, 20.0];
        let world = coord.to_world(&pixel).unwrap();
        // crval=0, cdelt=1, crpix=0, PC=I => world = pixel
        assert!((world[0] - 10.0).abs() < 1e-12);
        assert!((world[1] - 20.0).abs() < 1e-12);
    }

    #[test]
    fn linear_with_offset_and_scale() {
        let coord = LinearCoordinate::new(1, vec!["Frequency".into()], vec!["Hz".into()])
            .with_reference_value(vec![1.4e9])
            .with_reference_pixel(vec![100.0])
            .with_increment(vec![1e6]);

        // At crpix, world = crval
        let world = coord.to_world(&[100.0]).unwrap();
        assert!((world[0] - 1.4e9).abs() < 1.0);

        // 10 pixels above crpix
        let world = coord.to_world(&[110.0]).unwrap();
        assert!((world[0] - (1.4e9 + 10.0 * 1e6)).abs() < 1.0);
    }

    #[test]
    fn linear_roundtrip() {
        let coord = LinearCoordinate::new(2, vec![], vec![])
            .with_reference_value(vec![100.0, 200.0])
            .with_reference_pixel(vec![50.0, 50.0])
            .with_increment(vec![2.0, 3.0]);

        let pixel = vec![75.0, 30.0];
        let world = coord.to_world(&pixel).unwrap();
        let back = coord.to_pixel(&world).unwrap();

        assert!((back[0] - pixel[0]).abs() < 1e-10);
        assert!((back[1] - pixel[1]).abs() < 1e-10);
    }

    #[test]
    fn linear_with_rotation() {
        // 90-degree rotation
        let mut pc = Array2::zeros((2, 2));
        pc[[0, 1]] = -1.0;
        pc[[1, 0]] = 1.0;

        let coord = LinearCoordinate::new(2, vec![], vec![])
            .with_increment(vec![1.0, 1.0])
            .with_pc_matrix(pc);

        let pixel = vec![1.0, 0.0];
        let world = coord.to_world(&pixel).unwrap();
        // With 90-deg rotation: world = (0, 1)
        assert!((world[0]).abs() < 1e-12);
        assert!((world[1] - 1.0).abs() < 1e-12);

        // Roundtrip
        let back = coord.to_pixel(&world).unwrap();
        assert!((back[0] - pixel[0]).abs() < 1e-10);
        assert!((back[1] - pixel[1]).abs() < 1e-10);
    }

    #[test]
    fn dimension_mismatch_error() {
        let coord = LinearCoordinate::new(2, vec![], vec![]);
        assert!(coord.to_world(&[1.0]).is_err());
        assert!(coord.to_pixel(&[1.0, 2.0, 3.0]).is_err());
    }

    #[test]
    fn coordinate_trait_methods() {
        let coord = LinearCoordinate::new(
            2,
            vec!["X".into(), "Y".into()],
            vec!["m".into(), "m".into()],
        )
        .with_reference_value(vec![10.0, 20.0])
        .with_reference_pixel(vec![5.0, 5.0])
        .with_increment(vec![0.1, 0.2]);

        assert_eq!(coord.coordinate_type(), CoordinateType::Linear);
        assert_eq!(coord.n_pixel_axes(), 2);
        assert_eq!(coord.n_world_axes(), 2);
        assert_eq!(coord.reference_value(), vec![10.0, 20.0]);
        assert_eq!(coord.reference_pixel(), vec![5.0, 5.0]);
        assert_eq!(coord.increment(), vec![0.1, 0.2]);
        assert_eq!(coord.axis_names(), vec!["X", "Y"]);
        assert_eq!(coord.axis_units(), vec!["m", "m"]);
    }

    #[test]
    fn to_record_contains_fields() {
        let coord = LinearCoordinate::new(1, vec!["X".into()], vec!["m".into()]);
        let rec = coord.to_record();
        assert!(rec.get("coordinate_type").is_some());
        assert!(rec.get("crval").is_some());
        assert!(rec.get("cdelt").is_some());
        assert!(rec.get("crpix").is_some());
        assert!(rec.get("pc").is_some());
    }

    #[test]
    fn record_roundtrip() {
        let pc = Array2::from_shape_vec((2, 2), vec![1.0, 0.1, -0.2, 0.9]).unwrap();
        let coord = LinearCoordinate::new(
            2,
            vec!["X".into(), "Y".into()],
            vec!["m".into(), "m".into()],
        )
        .with_reference_value(vec![10.0, 20.0])
        .with_reference_pixel(vec![5.0, 6.0])
        .with_increment(vec![0.5, 1.5])
        .with_pc_matrix(pc.clone());

        let restored = LinearCoordinate::from_record(&coord.to_record()).unwrap();

        assert_eq!(restored.reference_value(), vec![10.0, 20.0]);
        assert_eq!(restored.reference_pixel(), vec![5.0, 6.0]);
        assert_eq!(restored.increment(), vec![0.5, 1.5]);
        assert_eq!(restored.axis_names(), vec!["X", "Y"]);
        assert_eq!(restored.axis_units(), vec!["m", "m"]);
        assert_eq!(restored.pc_matrix(), &pc);
    }

    #[test]
    fn to_record_writes_casacores_matrix_the_pc_transposed() {
        let pc = Array2::from_shape_vec((2, 2), vec![1.0, 0.25, -0.5, 2.0]).unwrap();
        let coord = LinearCoordinate::new(
            2,
            vec!["X".into(), "Y".into()],
            vec!["m".into(), "m".into()],
        )
        .with_pc_matrix(pc);

        let record = coord.to_record();
        let Some(Value::Array(ArrayValue::Float64(pc_record))) = record.get("pc") else {
            panic!("linear record should contain a float64 pc array");
        };
        assert_eq!(pc_record.shape(), &[2, 2]);
        // casacore's matrix(i, j) is PC(j, i) ...
        assert_eq!(
            pc_record.iter().copied().collect::<Vec<_>>(),
            vec![1.0, -0.5, 0.25, 2.0]
        );
        // ... stored column by column, as casacore stores arrays.
        assert_eq!(
            pc_record.as_slice_memory_order().unwrap(),
            &[1.0, 0.25, -0.5, 2.0]
        );
    }

    #[test]
    fn invert_identity() {
        let m = Array2::eye(3);
        let inv = invert_matrix(&m).unwrap();
        for i in 0..3 {
            for j in 0..3 {
                let expected = if i == j { 1.0 } else { 0.0 };
                assert!((inv[[i, j]] - expected).abs() < 1e-12);
            }
        }
    }

    #[test]
    fn invert_2x2() {
        let m = Array2::from_shape_vec((2, 2), vec![1.0, 2.0, 3.0, 4.0]).unwrap();
        let inv = invert_matrix(&m).unwrap();
        // M * M^-1 should be identity
        let prod = m.dot(&inv);
        for i in 0..2 {
            for j in 0..2 {
                let expected = if i == j { 1.0 } else { 0.0 };
                assert!(
                    (prod[[i, j]] - expected).abs() < 1e-10,
                    "prod[{i},{j}] = {}",
                    prod[[i, j]]
                );
            }
        }
    }

    #[test]
    fn invert_matrix_rejects_rank_deficient_and_non_finite_and_keeps_scaled_invertibles() {
        // Rank-2 3x3 and rank-1 2x2 matrices with non-zero floating-point residual pivots.
        let rank2 =
            Array2::from_shape_vec((3, 3), vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 9.0])
                .unwrap();
        assert!(matches!(
            invert_matrix(&rank2),
            Err(CoordinateError::SingularTransform(_))
        ));
        let rank1 = Array2::from_shape_vec((2, 2), vec![0.1, 0.3, 0.7, 2.1]).unwrap();
        assert!(matches!(
            invert_matrix(&rank1),
            Err(CoordinateError::SingularTransform(_))
        ));
        let subnormal = Array2::from_shape_vec((1, 1), vec![1e-309]).unwrap();
        assert!(matches!(
            invert_matrix(&subnormal),
            Err(CoordinateError::SingularTransform(_))
        ));
        let overflow = Array2::from_shape_vec((2, 2), vec![1e-308, 1.0, 0.0, 1e-308]).unwrap();
        assert!(matches!(
            invert_matrix(&overflow),
            Err(CoordinateError::SingularTransform(_))
        ));
        let nan_m = Array2::from_shape_vec((2, 2), vec![1.0, f64::NAN, 0.0, 1.0]).unwrap();
        assert!(matches!(
            invert_matrix(&nan_m),
            Err(CoordinateError::SingularTransform(_))
        ));

        // Well-conditioned matrices across extreme scales must still invert accurately.
        for scale in [1e-16, 1e-200, 1e200] {
            let scaled = Array2::eye(2) * scale;
            let inv = invert_matrix(&scaled).unwrap();
            let prod = scaled.dot(&inv);
            assert!((prod[[0, 0]] - 1.0).abs() < 1e-12);
            assert!((prod[[1, 1]] - 1.0).abs() < 1e-12);
        }
        let mixed = Array2::from_shape_vec((2, 2), vec![1e-150, 0.0, 0.0, 1e150]).unwrap();
        let inv = invert_matrix(&mixed).unwrap();
        assert!((inv[[0, 0]] - 1e150).abs() <= 1e135);
        assert!((inv[[1, 1]] - 1e-150).abs() <= 1e-165);
    }

    #[test]
    fn linear_rejects_non_finite_and_invalid_record_pc_and_accepts_small_cdelt() {
        let small = LinearCoordinate::new(1, vec![], vec![]).with_increment(vec![1e-305]);
        assert!((small.to_pixel(&[1e-305]).unwrap()[0] - 1.0).abs() < 1e-12);

        let nan_cdelt = LinearCoordinate::new(1, vec![], vec![]).with_increment(vec![f64::NAN]);
        assert!(nan_cdelt.to_pixel(&[1.0]).is_err());

        let coord = LinearCoordinate::new(1, vec![], vec![]).with_increment(vec![10.0]);
        assert!(coord.to_world(&[f64::NAN]).is_err());
        assert!(coord.to_world(&[1e308]).is_err());
        assert!(coord.to_pixel(&[f64::INFINITY]).is_err());

        let mut bad_pc = coord.to_record();
        bad_pc.upsert("pc", Value::Scalar(ScalarValue::String("bad".into())));
        assert!(LinearCoordinate::from_record(&bad_pc).is_err());

        let mut nan_crpix = coord.to_record();
        nan_crpix.upsert(
            "crpix",
            Value::Array(ArrayValue::from_f64_vec(vec![f64::NAN])),
        );
        assert!(LinearCoordinate::from_record(&nan_crpix).is_err());

        let nan_crval =
            LinearCoordinate::new(1, vec![], vec![]).with_reference_value(vec![f64::NAN]);
        assert!(nan_crval.to_world(&[0.0]).is_err());
        assert!(nan_crval.to_pixel(&[0.0]).is_err());
    }

    #[test]
    fn kept_axes_rejects_out_of_range_and_duplicate_indices() {
        let coord = LinearCoordinate::new(2, vec!["X".into(), "Y".into()], vec!["m".into(); 2]);
        assert!(coord.kept_axes(&[]).is_none());
        assert!(coord.kept_axes(&[2]).is_none());
        assert!(coord.kept_axes(&[0, 0]).is_none());
        let swapped = coord.kept_axes(&[1, 0]).unwrap();
        assert_eq!(swapped.axis_names(), vec!["Y", "X"]);
    }
}
