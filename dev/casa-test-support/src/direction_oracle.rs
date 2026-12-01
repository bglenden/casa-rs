// SPDX-License-Identifier: LGPL-3.0-or-later
//! C++ casacore `DirectionCoordinate` oracle.

#[cfg(has_casacore_cpp)]
use crate::oracle_runtime::CasacoreOracleRuntime;
use crate::oracle_runtime::{OracleError, oracle_operation};

#[cfg(has_casacore_cpp)]
unsafe extern "C" {
    fn cpp_direction_to_pixel(
        projection: *const std::ffi::c_char,
        parameters: *const f64,
        parameter_count: usize,
        reference: *const f64,
        increment: *const f64,
        reference_pixel: *const f64,
        world: *const f64,
        pixel_out: *mut f64,
        out_error: *mut *mut std::ffi::c_char,
    ) -> i32;
}

/// Convert a J2000 longitude and latitude in radians to a zero-based pixel
/// with casacore's `DirectionCoordinate::toPixel`. The projection uses the
/// supplied FITS parameters, an identity PC matrix and default pole values.
#[cfg_attr(not(has_casacore_cpp), allow(unused_variables))]
pub fn direction_to_pixel(
    projection: &str,
    parameters: &[f64],
    reference: [f64; 2],
    increment: [f64; 2],
    reference_pixel: [f64; 2],
    world: [f64; 2],
) -> Result<[f64; 2], OracleError> {
    const OPERATION: &str = "direction.to_pixel";
    oracle_operation!(OPERATION, {
        let projection = CasacoreOracleRuntime::c_string("projection name", projection)?;
        let mut pixel = [0.0; 2];
        let mut error = std::ptr::null_mut();
        // DirectionCoordinate::toPixel uses a static scratch vector. The
        // oracle operation holds the imaging lock for the entire C++ call.
        unsafe {
            let status = cpp_direction_to_pixel(
                projection.as_ptr(),
                parameters.as_ptr(),
                parameters.len(),
                reference.as_ptr(),
                increment.as_ptr(),
                reference_pixel.as_ptr(),
                world.as_ptr(),
                pixel.as_mut_ptr(),
                &mut error,
            );
            CasacoreOracleRuntime::cpp_status(
                OPERATION,
                status,
                error,
                crate::oracle_ffi::cpp_table_free_error,
            )?;
        }
        Ok(pixel)
    })
}
